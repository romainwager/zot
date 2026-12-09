//go:build scrub

package extensions_test

import (
	"os"
	"path"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/smartystreets/goconvey/convey"

	"zotregistry.dev/zot/v2/pkg/api/config"
	"zotregistry.dev/zot/v2/pkg/extensions"
	extconf "zotregistry.dev/zot/v2/pkg/extensions/config"
	"zotregistry.dev/zot/v2/pkg/extensions/monitoring"
	"zotregistry.dev/zot/v2/pkg/log"
	"zotregistry.dev/zot/v2/pkg/scheduler"
	"zotregistry.dev/zot/v2/pkg/storage"
	"zotregistry.dev/zot/v2/pkg/storage/local"
	storageTypes "zotregistry.dev/zot/v2/pkg/storage/types"
	test "zotregistry.dev/zot/v2/pkg/test/common"
	. "zotregistry.dev/zot/v2/pkg/test/image-utils"
)

// listingStore counts how the repositories of a store are looked up.
type listingStore struct {
	storageTypes.ImageStore

	listings atomic.Int64
	lookups  atomic.Int64
}

func (store *listingStore) GetRepositories() ([]string, error) {
	store.listings.Add(1)

	return store.ImageStore.GetRepositories()
}

func (store *listingStore) GetNextRepository(processedRepos map[string]struct{}) (string, error) {
	store.lookups.Add(1)

	return store.ImageStore.GetNextRepository(processedRepos)
}

func TestScrubGeneratorListing(t *testing.T) {
	Convey("A scrub run lists the repositories once, and checks each of them", t, func() {
		logFile := test.MakeTempFile(t, "zot-log.txt")
		logPath := logFile.Name()

		logger := log.NewLoggerWithWriter("debug", logFile)
		metrics := monitoring.NewNopMetricServer()
		rootDir := t.TempDir()

		imgStore := local.NewImageStore(rootDir, false, false, logger, metrics, nil, nil, nil, nil)
		repos := []string{"a/repo", "b", "c/repo"}

		for _, repo := range repos {
			err := WriteImageToFileSystem(CreateRandomImage(), repo, "v1",
				storage.StoreController{DefaultStore: imgStore})
			So(err, ShouldBeNil)
		}

		store := &listingStore{ImageStore: imgStore}
		enabled := true

		conf := config.New()
		conf.Extensions = &extconf.ExtensionConfig{
			Scrub: &extconf.ScrubConfig{Enable: &enabled, Interval: time.Hour},
		}

		sch := scheduler.NewScheduler(conf, metrics, logger)

		extensions.EnableScrubExtension(conf, logger, storage.StoreController{DefaultStore: store}, sch)

		sch.RunScheduler()
		defer sch.Shutdown()

		for _, repo := range repos {
			found, err := test.ReadLogFileAndSearchString(logPath,
				"scrub successfully completed for "+path.Join(rootDir, repo), time.Minute)
			So(err, ShouldBeNil)
			So(found, ShouldBeTrue)
		}

		So(store.listings.Load(), ShouldEqual, 1)
		So(store.lookups.Load(), ShouldEqual, 0)

		data, err := os.ReadFile(logPath)
		So(err, ShouldBeNil)
		So(string(data), ShouldNotContainSubstring, "failed to run scrub for")
	})
}
