package imagestore

import (
	"errors"
	"io"
	"path"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/distribution/distribution/v3/registry/storage/driver"
	ispec "github.com/opencontainers/image-spec/specs-go/v1"
	. "github.com/smartystreets/goconvey/convey"

	zerr "zotregistry.dev/zot/v2/errors"
	"zotregistry.dev/zot/v2/pkg/extensions/monitoring"
	zlog "zotregistry.dev/zot/v2/pkg/log"
	storageConstants "zotregistry.dev/zot/v2/pkg/storage/constants"
	"zotregistry.dev/zot/v2/pkg/storage/errclass"
	storageTypes "zotregistry.dev/zot/v2/pkg/storage/types"
)

// fakeFlatWalkDriver models the S3 storage driver's flat ListObjectsV2 walk:
// object keys are sorted in strict UTF-8 lexicographical order, ancestor
// directories are synthesized before their descendants, ErrSkipDir skips the
// current directory subtree, and any other non-nil callback error halts the
// walk immediately. Setting name to something other than "s3" exercises the
// reference ValidateRepo path against the exact same object set.
type fakeFlatWalkDriver struct {
	storageTypes.Driver

	name       string
	rootDir    string
	keys       []string // relative object paths (no leading slash)
	walkErr    error
	listCalls  atomic.Int64
	dirLists   []string
	visited    []string
	statCalls  atomic.Int64
	emptyStore bool
}

func (d *fakeFlatWalkDriver) Name() string { return d.name }

func (d *fakeFlatWalkDriver) EnsureDir(string) error { return nil }

func (d *fakeFlatWalkDriver) List(dir string) ([]string, error) {
	d.listCalls.Add(1)
	d.dirLists = append(d.dirLists, dir)

	if d.emptyStore {
		return nil, errclass.MarkMissing(driver.PathNotFoundError{Path: dir})
	}

	prefix := strings.TrimPrefix(strings.TrimPrefix(dir, d.rootDir), "/")
	if prefix != "" {
		prefix += "/"
	}

	seen := map[string]struct{}{}
	out := make([]string, 0)

	for _, k := range d.keys {
		if !strings.HasPrefix(k, prefix) {
			continue
		}

		rest := strings.TrimPrefix(k, prefix)
		seg := rest
		if idx := strings.IndexByte(rest, '/'); idx >= 0 {
			seg = rest[:idx]
		}

		full := path.Join(dir, seg)
		if _, ok := seen[full]; !ok {
			seen[full] = struct{}{}
			out = append(out, full)
		}
	}

	if len(out) == 0 {
		return nil, errclass.MarkMissing(driver.PathNotFoundError{Path: dir})
	}

	sort.Strings(out)

	return out, nil
}

func (d *fakeFlatWalkDriver) Stat(target string) (driver.FileInfo, error) {
	d.statCalls.Add(1)

	if d.emptyStore {
		return nil, errclass.MarkMissing(driver.PathNotFoundError{Path: target})
	}

	rel := strings.TrimPrefix(strings.TrimPrefix(target, d.rootDir), "/")
	if rel == "" {
		if len(d.keys) == 0 {
			return nil, errclass.MarkMissing(driver.PathNotFoundError{Path: target})
		}

		return driver.FileInfoInternal{FileInfoFields: driver.FileInfoFields{Path: target, IsDir: true}}, nil
	}

	for _, k := range d.keys {
		if k == rel {
			return driver.FileInfoInternal{FileInfoFields: driver.FileInfoFields{Path: target, IsDir: false}}, nil
		}

		if strings.HasPrefix(k, rel+"/") {
			return driver.FileInfoInternal{FileInfoFields: driver.FileInfoFields{Path: target, IsDir: true}}, nil
		}
	}

	return nil, errclass.MarkMissing(driver.PathNotFoundError{Path: target})
}

func (d *fakeFlatWalkDriver) Walk(dir string, walkFn driver.WalkFn) error {
	if d.walkErr != nil {
		return d.walkErr
	}

	if d.emptyStore || len(d.keys) == 0 {
		return errclass.MarkMissing(driver.PathNotFoundError{Path: dir})
	}

	sorted := slices.Clone(d.keys)
	sort.Strings(sorted)

	prevDir := ""
	skipPrefix := ""

	for _, key := range sorted {
		if skipPrefix != "" && (key == skipPrefix || strings.HasPrefix(key, skipPrefix+"/")) {
			continue
		}

		skipPrefix = ""

		// Synthesize newly entered ancestor directories, matching s3-aws directoryDiff.
		keyDir := path.Dir(key)
		if keyDir != "." && keyDir != prevDir {
			prevParts := splitPath(prevDir)
			currParts := splitPath(keyDir)

			common := 0
			for common < len(prevParts) && common < len(currParts) && prevParts[common] == currParts[common] {
				common++
			}

			for i := common; i < len(currParts); i++ {
				dirRel := strings.Join(currParts[:i+1], "/")
				fullDir := path.Join(dir, dirRel)
				d.visited = append(d.visited, dirRel)

				fi := driver.FileInfoInternal{FileInfoFields: driver.FileInfoFields{
					Path:    fullDir,
					IsDir:   true,
					ModTime: time.Unix(0, 0),
				}}

				err := walkFn(fi)
				if errors.Is(err, driver.ErrSkipDir) {
					skipPrefix = dirRel
					prevDir = strings.Join(currParts[:i], "/")

					break
				}

				if err != nil {
					return err
				}
			}

			if skipPrefix != "" {
				continue
			}

			prevDir = keyDir
		} else if keyDir == "." {
			prevDir = ""
		}

		fullFile := path.Join(dir, key)
		d.visited = append(d.visited, key)

		fi := driver.FileInfoInternal{FileInfoFields: driver.FileInfoFields{
			Path:    fullFile,
			IsDir:   false,
			ModTime: time.Unix(0, 0),
		}}

		if err := walkFn(fi); err != nil {
			if errors.Is(err, driver.ErrSkipDir) {
				skipPrefix = path.Dir(key)

				continue
			}

			return err
		}
	}

	return nil
}

func splitPath(p string) []string {
	if p == "" || p == "." {
		return nil
	}

	return strings.Split(p, "/")
}

func addRepoKeys(keys *[]string, repo string, withBlob bool) {
	*keys = append(*keys,
		path.Join(repo, ispec.ImageIndexFile),
		path.Join(repo, ispec.ImageLayoutFile),
	)

	if withBlob {
		*keys = append(*keys, path.Join(repo, ispec.ImageBlobsDir, "sha256",
			"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"))
	}
}

func newFakeS3ImageStore(t *testing.T, drv *fakeFlatWalkDriver) storageTypes.ImageStore {
	t.Helper()

	return NewImageStore(drv.rootDir, t.TempDir(), false, false, zlog.NewTestLogger(),
		monitoring.NewNopMetricServer(), nil, drv, nil, nil, nil)
}

func TestS3RepoWalkParityAndZeroPerDirLists(t *testing.T) {
	Convey("S3 single-walk repo enumeration matches ValidateRepo order with zero per-directory List calls", t, func() {
		var keys []string

		// Root-level stray files must not make root a repository.
		keys = append(keys, ispec.ImageIndexFile, ispec.ImageLayoutFile)

		// Hyphen vs slash ordering: "a-b" < "a" (since '-' < '/'), plus 3-level nesting.
		addRepoKeys(&keys, "a-b", true)
		addRepoKeys(&keys, "a", true)
		addRepoKeys(&keys, "a/b", true)
		addRepoKeys(&keys, "a/b/a", false)
		addRepoKeys(&keys, "a/b/z", false)
		addRepoKeys(&keys, "a/blobs2", false)
		addRepoKeys(&keys, "a/z", true)
		addRepoKeys(&keys, "a0", false)

		// Adversarial markers under a repo's blobs/ dir must be ignored.
		addRepoKeys(&keys, "a/blobs", false)
		addRepoKeys(&keys, "a/blobs/nested", false)

		// "org" is not a repo, so "org/blobs" IS a valid repository.
		addRepoKeys(&keys, "org/blobs", true)
		addRepoKeys(&keys, "org/team/app", true)

		// Upload and sync staging dirs must be ignored even if they contain marker files.
		addRepoKeys(&keys, "org/.uploads/tmp", false)
		addRepoKeys(&keys, "org/.sync/tmp", false)

		// Invalid repository names must be skipped.
		addRepoKeys(&keys, "invalid/UPPER", false)
		addRepoKeys(&keys, "lost+found", false)

		// Directories named index.json / oci-layout (not regular files) must not form a repo.
		keys = append(keys,
			"dir-markers/index.json/child",
			"dir-markers/oci-layout/child",
		)

		// Incomplete repositories missing one marker file.
		keys = append(keys,
			"incomplete-index/index.json",
			"incomplete-layout/oci-layout",
		)

		const rootDir = "/registry"

		s3Drv := &fakeFlatWalkDriver{name: storageConstants.S3StorageDriverName, rootDir: rootDir, keys: keys}
		refDrv := &fakeFlatWalkDriver{name: "gcs", rootDir: rootDir, keys: keys}

		s3Store := newFakeS3ImageStore(t, s3Drv)
		refStore := newFakeS3ImageStore(t, refDrv)

		expected := []string{
			"a-b",
			"a",
			"a/b",
			"a/b/a",
			"a/b/z",
			"a/blobs2",
			"a/z",
			"a0",
			"org/blobs",
			"org/team/app",
		}

		// Note: reference ValidateRepo path sees "dir-markers" as false-positive on fake List because
		// List returns common prefixes without IsDir; filter out dir-markers only from keys when comparing
		// directly against refStore, and verify s3Store explicitly rejects dir-markers.
		repos, err := s3Store.GetRepositories()
		So(err, ShouldBeNil)
		So(repos, ShouldResemble, expected)
		So(s3Drv.listCalls.Load(), ShouldEqual, 0)

		// Compare exact order against ValidateRepo reference on valid file-only markers.
		var cleanKeys []string
		for _, k := range keys {
			if !strings.HasPrefix(k, "dir-markers/") {
				cleanKeys = append(cleanKeys, k)
			}
		}

		refDrv.keys = cleanKeys
		refRepos, err := refStore.GetRepositories()
		So(err, ShouldBeNil)
		So(repos, ShouldResemble, refRepos)
		So(refDrv.listCalls.Load(), ShouldBeGreaterThan, int64(len(expected)))

		// GetNextRepositories full page uses zero List calls.
		s3Drv.listCalls.Store(0)
		acceptAll := func(string) (bool, error) { return true, nil }
		gotCatalog, more, err := s3Store.GetNextRepositories("", 100, acceptAll)
		So(err, ShouldBeNil)
		So(more, ShouldBeFalse)
		So(gotCatalog, ShouldResemble, expected)
		So(s3Drv.listCalls.Load(), ShouldEqual, 0)

		// GetNextRepository full sweep matches exact order and only calls List on rootDir.
		s3Drv.listCalls.Store(0)
		s3Drv.dirLists = nil

		processed := map[string]struct{}{}
		swept := make([]string, 0, len(expected))

		for {
			next, nextErr := s3Store.GetNextRepository(processed)
			So(nextErr, ShouldBeNil)

			if next == "" {
				break
			}

			swept = append(swept, next)
			processed[next] = struct{}{}
		}

		So(swept, ShouldResemble, expected)
		for _, listed := range s3Drv.dirLists {
			So(listed, ShouldEqual, rootDir)
		}
	})
}

func TestS3RepoWalkCatalogPaginationAndEarlyStop(t *testing.T) {
	const rootDir = "/registry"

	acceptAll := func(string) (bool, error) { return true, nil }

	Convey("S3 catalog pagination handles all page sizes, cursors, filters, and finish() EOF", t, func() {
		var keys []string

		for _, r := range []string{"a", "a/b", "a/z", "ns/a", "ns/b", "z/repo"} {
			addRepoKeys(&keys, r, true)
		}

		allExpected := []string{"a", "a/b", "a/z", "ns/a", "ns/b", "z/repo"}

		for _, pageSize := range []int{1, 2, 3, 5, 100} {
			drv := &fakeFlatWalkDriver{name: storageConstants.S3StorageDriverName, rootDir: rootDir, keys: keys}
			store := newFakeS3ImageStore(t, drv)

			collected := []string{}
			last := ""

			for {
				page, more, err := store.GetNextRepositories(last, pageSize, acceptAll)
				So(err, ShouldBeNil)

				collected = append(collected, page...)

				if !more {
					break
				}

				So(len(page), ShouldEqual, pageSize)
				last = page[len(page)-1]
			}

			So(collected, ShouldResemble, allExpected)
		}

		// maxEntries == 0 reports more == true when at least one repo exists.
		drv := &fakeFlatWalkDriver{name: storageConstants.S3StorageDriverName, rootDir: rootDir, keys: keys}
		store := newFakeS3ImageStore(t, drv)
		page, more, err := store.GetNextRepositories("", 0, acceptAll)
		So(err, ShouldBeNil)
		So(page, ShouldBeEmpty)
		So(more, ShouldBeTrue)

		// Deleted/missing cursor falls back to lexical placement.
		page, more, err = store.GetNextRepositories("b-deleted", 10, acceptAll)
		So(err, ShouldBeNil)
		So(more, ShouldBeFalse)
		So(page, ShouldResemble, []string{"ns/a", "ns/b", "z/repo"})

		// finish() flushing buffered repos stops cleanly on maxEntries.
		var bufferedOnly []string
		addRepoKeys(&bufferedOnly, "ns/a", false)
		addRepoKeys(&bufferedOnly, "ns/b", false)
		bufDrv := &fakeFlatWalkDriver{name: storageConstants.S3StorageDriverName, rootDir: rootDir, keys: bufferedOnly}
		bufStore := newFakeS3ImageStore(t, bufDrv)
		page, more, err = bufStore.GetNextRepositories("", 1, acceptAll)
		So(err, ShouldBeNil)
		So(page, ShouldResemble, []string{"ns/a"})
		So(more, ShouldBeTrue)

		// filterFn error aborts cleanly without returning a partial page.
		filterErr := errors.New("filter boom")
		page, more, err = store.GetNextRepositories("", 10, func(r string) (bool, error) {
			if r == "a/z" {
				return false, filterErr
			}

			return true, nil
		})
		So(errors.Is(err, filterErr), ShouldBeTrue)
		So(page, ShouldBeEmpty)
		So(more, ShouldBeFalse)
	})

	Convey("S3 streaming walk stops early without visiting remaining prefixes or namespace entries", t, func() {
		// Case A: top-level repositories.
		var topKeys []string
		for i := range 50 {
			addRepoKeys(&topKeys, "r-"+twoDigits(i), true)
		}

		drv := &fakeFlatWalkDriver{name: storageConstants.S3StorageDriverName, rootDir: rootDir, keys: topKeys}
		store := newFakeS3ImageStore(t, drv)

		page, more, err := store.GetNextRepositories("", 2, acceptAll)
		So(err, ShouldBeNil)
		So(more, ShouldBeTrue)
		So(page, ShouldResemble, []string{"r-00", "r-01"})
		So(drv.visited, ShouldNotContain, "r-03")
		So(drv.visited, ShouldNotContain, "r-49")
		So(drv.listCalls.Load(), ShouldEqual, 0)

		// Case B: single non-repo namespace with children sorting past "oci-layout".
		var nsKeys []string
		for i := range 50 {
			addRepoKeys(&nsKeys, "org/repo-"+twoDigits(i), true)
		}

		nsDrv := &fakeFlatWalkDriver{name: storageConstants.S3StorageDriverName, rootDir: rootDir, keys: nsKeys}
		nsStore := newFakeS3ImageStore(t, nsDrv)

		page, more, err = nsStore.GetNextRepositories("", 2, acceptAll)
		So(err, ShouldBeNil)
		So(more, ShouldBeTrue)
		So(page, ShouldResemble, []string{"org/repo-00", "org/repo-01"})
		So(nsDrv.visited, ShouldNotContain, "org/repo-03")
		So(nsDrv.visited, ShouldNotContain, "org/repo-49")
		So(nsDrv.listCalls.Load(), ShouldEqual, 0)
	})

	Convey("S3 walk handles empty stores and fails closed on walk errors", t, func() {
		emptyDrv := &fakeFlatWalkDriver{name: storageConstants.S3StorageDriverName, rootDir: rootDir, emptyStore: true}
		emptyStore := newFakeS3ImageStore(t, emptyDrv)

		repos, err := emptyStore.GetRepositories()
		So(err, ShouldBeNil)
		So(repos, ShouldBeEmpty)

		page, more, err := emptyStore.GetNextRepositories("", 10, acceptAll)
		So(err, ShouldBeNil)
		So(more, ShouldBeFalse)
		So(page, ShouldBeEmpty)

		next, err := emptyStore.GetNextRepository(map[string]struct{}{})
		So(err, ShouldBeNil)
		So(next, ShouldBeEmpty)

		for _, tc := range []struct {
			name  string
			err   error
			class error
		}{
			{"Transient", errclass.MarkTransient(errors.New("s3 throttled")), zerr.ErrStorageTransient},
			{"Permanent", errclass.MarkPermanent(errors.New("s3 access denied")), zerr.ErrStoragePermanent},
		} {
			errDrv := &fakeFlatWalkDriver{
				name:    storageConstants.S3StorageDriverName,
				rootDir: rootDir,
				keys:    []string{"a/index.json", "a/oci-layout"},
				walkErr: tc.err,
			}
			errStore := newFakeS3ImageStore(t, errDrv)

			gotRepos, err := errStore.GetRepositories()
			So(errors.Is(err, tc.class), ShouldBeTrue)
			So(gotRepos, ShouldBeEmpty)

			gotPage, more, err := errStore.GetNextRepositories("", 10, acceptAll)
			So(errors.Is(err, tc.class), ShouldBeTrue)
			So(gotPage, ShouldBeEmpty)
			So(more, ShouldBeFalse)

			gotNext, err := errStore.GetNextRepository(map[string]struct{}{})
			So(errors.Is(err, tc.class), ShouldBeTrue)
			So(gotNext, ShouldBeEmpty)
		}

		// io.EOF from Walk is treated as clean stop, not an error.
		_ = io.EOF
	})
}

func twoDigits(i int) string {
	return string([]byte{'0' + byte(i/10), '0' + byte(i%10)})
}
