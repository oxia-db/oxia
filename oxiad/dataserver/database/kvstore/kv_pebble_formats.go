// Copyright 2023-2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package kvstore

import (
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/sstable"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/pkg/errors"
	"go.uber.org/multierr"

	"github.com/oxia-db/oxia/common/proto"

	"github.com/oxia-db/oxia/common/compare"
	"github.com/oxia-db/oxia/common/failpoint"
)

const (
	markerFileName                          = "oxia-key-encoding-format"
	keyEncodingFormatOldCompareHierarchical = "old-compare-hierarchical"
)

func makeDbBackupPath(path string) string {
	return path + "-backup"
}

// removeBackup removes the backup of the database at dbPath. It first syncs the
// rename that put the database in its place: a machine crash could otherwise
// undo the rename and keep the removal, and lose both databases.
func removeBackup(fs vfs.FS, dbPath string) error {
	if err := syncDir(fs, filepath.Dir(dbPath)); err != nil {
		return err
	}
	return fs.RemoveAll(makeDbBackupPath(dbPath))
}

func makeSwapTmpDbPath(path string, encoder compare.Encoder) string {
	return path + "-tmp-" + encoder.Name()
}

type pebbleDbConversion struct {
	dbPath     string
	log        *slog.Logger
	fs         vfs.FS
	failpoints *failpoint.Failpoints
}

func newPebbleDbConversion(log *slog.Logger, fs vfs.FS, dbPath string, failpoints *failpoint.Failpoints) *pebbleDbConversion {
	return &pebbleDbConversion{
		dbPath:     dbPath,
		log:        log,
		fs:         fs,
		failpoints: failpoints,
	}
}

func pathExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

func (p *pebbleDbConversion) configForOldCompareHierarchical() *pebble.Options {
	return &pebble.Options{
		Comparer:           OxiaSlashSpanComparer,
		FS:                 p.fs,
		DisableWAL:         true,
		Logger:             &pebbleLogger{p.log},
		FormatMajorVersion: pebble.FormatVirtualSSTables,
	}
}

func (p *pebbleDbConversion) configForNewerFormat() *pebble.Options {
	levelOptions := [7]pebble.LevelOptions{}
	levelOptions[0] = pebble.LevelOptions{
		BlockSize: 64 * 1024,
		Compression: func() *sstable.CompressionProfile {
			return sstable.NoCompression
		},
		FilterPolicy: bloom.FilterPolicy(10),
	}

	for i := 1; i < len(levelOptions); i++ {
		levelOptions[i] = pebble.LevelOptions{
			BlockSize: 64 * 1024,
			Compression: func() *sstable.CompressionProfile {
				return sstable.GoodCompression
			},
			FilterPolicy: bloom.FilterPolicy(10),
		}
	}
	return &pebble.Options{
		FS:                 p.fs,
		DisableWAL:         true,
		Logger:             &pebbleLogger{p.log},
		FormatMajorVersion: pebble.FormatVirtualSSTables,
		Levels:             levelOptions,
	}
}

// restoreBackup puts the backup of the database back in its place when the
// database is missing, which is how a crash in the middle of convertDb, or of
// pebbleSnapshotLoader.Complete, leaves it. It runs before getKeyEncoder, which
// reads the marker of the database.
func (p *pebbleDbConversion) restoreBackup() error {
	dbBackPath := makeDbBackupPath(p.dbPath)
	if pathExists(p.dbPath) || !pathExists(dbBackPath) {
		return nil
	}
	p.log.Info("Database backup found without primary database, indicating crash while it was replaced")
	return os.Rename(dbBackPath, p.dbPath)
}

func (p *pebbleDbConversion) checkConvertDB(desiredEncoding compare.Encoder) error {
	dbBackPath := makeDbBackupPath(p.dbPath)

	if !pathExists(p.dbPath) {
		// No db, no need to convert DB
		return nil
	}

	// DB already exists
	// Check if we need to clean up the backup, as previous backup cleanup may have failed.
	if pathExists(dbBackPath) {
		p.log.Info("Database backup found alongside primary database, indicating incomplete cleanup after it was replaced")
		if err := removeBackup(p.fs, p.dbPath); err != nil {
			return err
		}
	}

	var keyEncodingMarker string
	if markerData, err := os.ReadFile(filepath.Join(p.dbPath, markerFileName)); err != nil {
		if !os.IsNotExist(err) {
			return err
		}
		// Older versions were not setting the marker
		keyEncodingMarker = keyEncodingFormatOldCompareHierarchical
	} else {
		keyEncodingMarker = string(markerData)
	}

	if keyEncodingMarker == desiredEncoding.Name() {
		// Format is already correct, nothing to do
		return nil
	}

	switch keyEncodingMarker {
	case keyEncodingFormatOldCompareHierarchical:
		confOld := p.configForOldCompareHierarchical()
		confNew := p.configForNewerFormat()
		return p.convertDb(
			confOld, compare.EncoderNatural,
			confNew, desiredEncoding)

	case compare.EncoderNatural.Name():
		return p.convertDb(
			p.configForNewerFormat(), compare.EncoderNatural,
			p.configForNewerFormat(), desiredEncoding)

	case compare.EncoderHierarchical.Name():
		return p.convertDb(
			p.configForNewerFormat(), compare.EncoderHierarchical,
			p.configForNewerFormat(), desiredEncoding)

	default:
		p.log.Warn("Found unknown encoding type. No conversion performed",
			slog.String("keyEncodingMarker", keyEncodingMarker))
		return nil
	}
}

func getKeyEncoder(dbPath string, keySorting proto.KeySortingType) (compare.Encoder, error) {
	switch keySorting {
	case proto.KeySortingType_NATURAL:
		return compare.EncoderNatural, nil
	case proto.KeySortingType_HIERARCHICAL:
		return compare.EncoderHierarchical, nil
	}

	// If the sorting is not specific, check if it was already
	// set in the db marker
	var keyEncodingMarker string
	markerData, err := os.ReadFile(filepath.Join(dbPath, markerFileName))
	if err != nil {
		if !os.IsNotExist(err) {
			return nil, err
		}

		// Older versions were not setting the marker
		return compare.EncoderHierarchical, nil
	}

	keyEncodingMarker = string(markerData)

	switch keyEncodingMarker {
	case "natural":
		return compare.EncoderNatural, nil
	case "hierarchical":
		return compare.EncoderHierarchical, nil
	}

	return nil, errors.Errorf("unknown encoding sort type: %s", keySorting)
}

func createMarker(dbPath string, newEncodingFormat string) error {
	if err := os.MkdirAll(dbPath, 0755); err != nil {
		return err
	}

	markerPath := filepath.Join(dbPath, markerFileName)
	// Leave an up-to-date marker alone: rewriting it truncates it, and a machine
	// crash could then leave it empty, as the rewrite isn't synced
	if markerData, err := os.ReadFile(markerPath); err == nil && string(markerData) == newEncodingFormat {
		return nil
	}
	return os.WriteFile(markerPath, []byte(newEncodingFormat), 0600)
}

func (p *pebbleDbConversion) convertDb(
	oldConfig *pebble.Options, oldEncoder compare.Encoder,
	newConfig *pebble.Options, newEncoder compare.Encoder) error {
	startTime := time.Now()

	oldDb, err := pebble.Open(p.dbPath, oldConfig)
	if err != nil {
		return errors.Wrap(err, "failed to open old database")
	}

	// Close the databases on any failure from here on: a leaked one would keep
	// its Pebble lock and fail every later open of the shard
	oldDbSizeMB := float64(oldDb.Metrics().DiskSpaceUsage()) / 1024 / 1024

	p.log.Info("Starting conversion of db",
		slog.String("path", p.dbPath),
		slog.String("oldEncodingFormat", oldEncoder.Name()),
		slog.String("newEncodingFormat", newEncoder.Name()),
		slog.Float64("size-mb", oldDbSizeMB))

	newDbPath := makeSwapTmpDbPath(p.dbPath, newEncoder)
	oldDbBackupPath := makeDbBackupPath(p.dbPath)
	if pathExists(newDbPath) {
		p.log.Info("Removing previous temp conversion db", slog.String("path", newDbPath))
		if err := os.RemoveAll(newDbPath); err != nil {
			return multierr.Append(err, oldDb.Close())
		}
	}

	if err := createMarker(newDbPath, newEncoder.Name()); err != nil {
		return multierr.Append(err, oldDb.Close())
	}

	newDb, err := pebble.Open(newDbPath, newConfig)
	if err != nil {
		return multierr.Append(errors.Wrap(err, "failed to open new database"), oldDb.Close())
	}

	if err := p.copyData(oldDb, oldEncoder, newDb, newEncoder); err != nil {
		return multierr.Combine(errors.Wrap(err, "failed to copy db data"), oldDb.Close(), newDb.Close())
	}

	if err := oldDb.Close(); err != nil {
		return multierr.Append(errors.Wrap(err, "failed to close old database"), newDb.Close())
	}

	if err := newDb.Close(); err != nil {
		return errors.Wrap(err, "failed to close new database")
	}

	if err := p.failpoints.Fail("convertDb.backupOldDb", os.Rename(p.dbPath, oldDbBackupPath)); err != nil {
		return errors.Wrap(err, "failed to backup old database")
	}

	if err = p.failpoints.Trigger("convertCrashAfterMoveOldDb"); err != nil {
		return err
	}

	if err := os.Rename(newDbPath, p.dbPath); err != nil {
		return errors.Wrap(err, "failed to rename new database")
	}

	if err = p.failpoints.Trigger("convertCrashAfterMoveNewDb"); err != nil {
		return err
	}

	// Delete the backup DB
	if err := os.RemoveAll(oldDbBackupPath); err != nil {
		return errors.Wrap(err, "failed to clean up old database backup")
	}

	duration := time.Since(startTime)
	throughput := oldDbSizeMB / duration.Seconds()
	p.log.Info("Completed conversion of db",
		slog.String("path", p.dbPath),
		slog.Duration("elapsed-time", duration),
		slog.Float64("throughput-mbps", throughput))
	return nil
}

const maxBatchCount = 1000

func (p *pebbleDbConversion) copyData(from *pebble.DB, fromEncoder compare.Encoder,
	to *pebble.DB, toEncoder compare.Encoder) (err error) {
	it, err := from.NewIter(&pebble.IterOptions{})
	if err = p.failpoints.Fail("copyData.newIter", err); err != nil {
		return closeFailedIter(it, err)
	}

	it.First()

	wb := to.NewBatch()
	// Closes the iterator and whichever batch is current when returning; full
	// batches are closed when they are replaced
	defer func() {
		err = multierr.Combine(err, wb.Close(), it.Close())
	}()
	batchCount := 0
	for it.Valid() {
		key := fromEncoder.Decode(it.Key())
		value, err := it.ValueAndErr()
		if err != nil {
			return err
		}

		encodedKey := toEncoder.Encode(key)
		if err := p.failpoints.Fail("copyData.set", wb.Set(encodedKey, value, pebble.NoSync)); err != nil {
			return err
		}

		if batchCount++; batchCount >= maxBatchCount {
			if err := p.failpoints.Fail("copyData.commitBatch", wb.Commit(pebble.NoSync)); err != nil {
				return err
			}

			full := wb
			wb = to.NewBatch()
			batchCount = 0
			if err := p.failpoints.Fail("copyData.closeBatch", full.Close()); err != nil {
				return err
			}
		}

		it.Next()
	}

	// The iteration also stops when a read fails
	if err := it.Error(); err != nil {
		return err
	}

	// Commit the last batch
	if batchCount > 0 {
		if err := p.failpoints.Fail("copyData.commitLastBatch", wb.Commit(pebble.NoSync)); err != nil {
			return err
		}
	}

	// Ensure everything is flushed to disk
	return to.Flush()
}
