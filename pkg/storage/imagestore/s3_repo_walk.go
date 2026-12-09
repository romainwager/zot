package imagestore

import (
	"path"
	"path/filepath"
	"strings"

	"github.com/distribution/distribution/v3/registry/storage/driver"
	ispec "github.com/opencontainers/image-spec/specs-go/v1"

	zreg "zotregistry.dev/zot/v2/pkg/regexp"
	storageConstants "zotregistry.dev/zot/v2/pkg/storage/constants"
)

// s3DirFrame tracks an open ancestor directory during an S3 flat Walk.
//
// The S3 storage driver's Walk paginates ListObjectsV2 without a delimiter,
// returning keys in strict UTF-8 lexicographical order and synthesizing
// ancestor directories before their descendants. An S3 repository is valid
// when its directory holds both index.json and oci-layout (remote stores
// do not require a blobs/ directory).
//
// Because nested repositories whose names sort before "oci-layout" (such as
// "a/b" inside "a") are visited before "a/index.json" and "a/oci-layout",
// their emissions are held in the nearest unresolved ancestor's pending
// slice until that ancestor resolves. That preserves the exact parent-before-
// child walk order of ValidateRepo, filters out anything under "<repo>/blobs"
// once the parent resolves as a repository, and resolves non-repo namespaces
// as soon as any direct child sorts past "oci-layout" so catalog pagination
// can still stop early with io.EOF.
type s3DirFrame struct {
	rel       string
	hasIndex  bool
	hasLayout bool
	resolved  bool
	pending   []string
}

type s3RepoWalker struct {
	rootDir string
	emit    func(repo string) error
	stack   []s3DirFrame
}

func (is *ImageStore) useS3RepoWalk() bool {
	return is.storeDriver.Name() == storageConstants.S3StorageDriverName
}

func (is *ImageStore) walkS3Repos(emit func(repo string) error) error {
	walker := s3RepoWalker{
		rootDir: is.rootDir,
		emit:    emit,
	}

	err := is.storeDriver.Walk(is.rootDir, walker.visit)
	if err == nil {
		err = walker.finish()
	}

	return err
}

func (w *s3RepoWalker) visit(fileInfo driver.FileInfo) error {
	rel, err := filepath.Rel(w.rootDir, fileInfo.Path())
	if err != nil {
		return nil //nolint:nilerr // ignore paths that are not under root dir
	}

	rel = filepath.ToSlash(rel)
	if rel == "" || rel == "." || strings.HasPrefix(rel, "..") {
		return nil
	}

	if fileInfo.IsDir() {
		return w.onDir(rel)
	}

	return w.onFile(rel)
}

func (w *s3RepoWalker) onDir(rel string) error {
	parentRel := path.Dir(rel)
	base := path.Base(rel)

	if err := w.popUntil(parentRel); err != nil {
		return err
	}

	if len(w.stack) > 0 {
		topIdx := len(w.stack) - 1
		if w.stack[topIdx].rel == parentRel &&
			!w.stack[topIdx].resolved && base > ispec.ImageLayoutFile {
			if err := w.resolveNonRepo(topIdx); err != nil {
				return err
			}
		}
	}

	if isUploadDir(base) || !zreg.FullNameRegexp.MatchString(rel) {
		return driver.ErrSkipDir
	}

	w.stack = append(w.stack, s3DirFrame{rel: rel})

	return nil
}

func (w *s3RepoWalker) onFile(rel string) error {
	parentRel := path.Dir(rel)
	if parentRel == "." || parentRel == "" {
		return w.popUntil("")
	}

	if err := w.popUntil(parentRel); err != nil {
		return err
	}

	if len(w.stack) == 0 || w.stack[len(w.stack)-1].rel != parentRel {
		return nil
	}

	topIdx := len(w.stack) - 1
	top := &w.stack[topIdx]
	base := path.Base(rel)

	switch base {
	case ispec.ImageIndexFile:
		top.hasIndex = true
	case ispec.ImageLayoutFile:
		top.hasLayout = true
	}

	if !top.resolved && top.hasIndex && top.hasLayout {
		return w.resolveRepo(topIdx)
	}

	if !top.resolved && base > ispec.ImageLayoutFile {
		return w.resolveNonRepo(topIdx)
	}

	return nil
}

func (w *s3RepoWalker) finish() error {
	return w.popUntil("")
}

func (w *s3RepoWalker) popUntil(parentRel string) error {
	for len(w.stack) > 0 {
		topIdx := len(w.stack) - 1
		topRel := w.stack[topIdx].rel

		if parentRel != "" && parentRel != "." &&
			(topRel == parentRel || strings.HasPrefix(parentRel, topRel+"/")) {
			break
		}

		if !w.stack[topIdx].resolved {
			if err := w.resolveNonRepo(topIdx); err != nil {
				return err
			}
		}

		w.stack = w.stack[:topIdx]
	}

	return nil
}

func (w *s3RepoWalker) nearestUnresolvedAncestor(idx int) *s3DirFrame {
	for k := idx - 1; k >= 0; k-- {
		if !w.stack[k].resolved {
			return &w.stack[k]
		}
	}

	return nil
}

func (w *s3RepoWalker) resolveRepo(idx int) error {
	frame := &w.stack[idx]
	frame.resolved = true

	blobsPath := frame.rel + "/" + ispec.ImageBlobsDir
	blobsPrefix := blobsPath + "/"

	pending := frame.pending
	frame.pending = nil

	filtered := pending[:0]
	for _, p := range pending {
		if p == blobsPath || strings.HasPrefix(p, blobsPrefix) {
			continue
		}

		filtered = append(filtered, p)
	}

	if ancestor := w.nearestUnresolvedAncestor(idx); ancestor != nil {
		ancestor.pending = append(ancestor.pending, frame.rel)
		ancestor.pending = append(ancestor.pending, filtered...)

		return nil
	}

	if err := w.emit(frame.rel); err != nil {
		return err
	}

	for _, p := range filtered {
		if err := w.emit(p); err != nil {
			return err
		}
	}

	return nil
}

func (w *s3RepoWalker) resolveNonRepo(idx int) error {
	frame := &w.stack[idx]
	frame.resolved = true

	pending := frame.pending
	frame.pending = nil

	if len(pending) == 0 {
		return nil
	}

	if ancestor := w.nearestUnresolvedAncestor(idx); ancestor != nil {
		ancestor.pending = append(ancestor.pending, pending...)

		return nil
	}

	for _, p := range pending {
		if err := w.emit(p); err != nil {
			return err
		}
	}

	return nil
}
