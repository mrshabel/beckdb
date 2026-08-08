package beck

import (
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// DB represents a collection of buckets persisted to a file on disk.
// Data access needs to be performed on an opened database instance
// ErrDatabaseNotOpen is returned if db is not opened while attempting to access a file
type BeckDB struct {
	keyDir         *keyDir
	activeDatafile *datafile
	// map of file ids to datafiles
	oldDataFiles map[int]*datafile

	activeIndex int
	cfg         *Config
	mu          sync.RWMutex
	opened      bool

	// signal for background workers to stop
	stopCh chan struct{}
	// track background workers
	wg sync.WaitGroup
}

// Open a new or existing beck datastore with additional options.
// Valid options include sync on put (if this writer would
// prefer to sync the write file after every write operation).
// The directory must be readable and writable by this process, and
// only one process may open a Bitcask with read write at a time.
func Open(cfg *Config) (*BeckDB, error) {
	db := &BeckDB{
		oldDataFiles: make(map[int]*datafile),
		stopCh:       make(chan struct{}),
		opened:       true,
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	db.cfg = cfg

	// setup keydir
	db.keyDir = NewKeyDir()

	// get all existing datafiles
	recentFileID := 0
	datafiles, err := getDatafiles(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	for idx, dfPath := range datafiles {
		fileID, err := getFileID(dfPath)
		if err != nil {
			continue
		}

		// replay data from hint file/datafile into keydir. fallback is the datafile
		err = db.replayFromHintFile(getHintFilePath(cfg.DataDir, fileID), fileID)
		if err != nil {
			// fallback on err
			err = db.replayFromDataFile(dfPath, fileID)
		} else {
			err = db.replayFromDataFile(dfPath, fileID)
		}

		if err != nil {
			return nil, fmt.Errorf("failed to replay data into keydir from datafile %v: %w", dfPath, err)
		}

		// now load datafile
		df, err := NewDatafile(dfPath, true, false, 0)
		if err != nil {
			return nil, fmt.Errorf("failed to open datafile, path=(%s): %w", dfPath, err)
		}

		db.mu.Lock()
		db.oldDataFiles[fileID] = df
		db.mu.Unlock()

		// update most recent datafile to last entry
		if idx == len(datafiles)-1 {
			recentFileID = fileID
		}
	}

	// setup active file
	db.activeIndex = recentFileID + 1
	activeDfPath := getDatafilePath(cfg.DataDir, db.activeIndex)
	db.activeDatafile, err = NewDatafile(activeDfPath, false, cfg.SyncOnWrite, cfg.SyncInterval)
	if err != nil {
		return nil, fmt.Errorf("failed to setup active datafile, path=(%s): %w", activeDfPath, err)
	}

	// TODO: setup a lockfile to allow only a single writer to update db if multiple processes open it in rw mode.
	// this will prevent database corruption

	// periodically flush buffer if user background sync
	if !cfg.ReadOnly && !cfg.SyncOnWrite {
		go db.Sync()
	}

	// monitor active datafile and merge old datafiles
	db.wg.Add(2)
	go db.runMerge()
	go db.runTrackActiveDatafile()

	return db, nil
}

// Get retrieves a value by key from a the datastore. An error is returned if the key is not found
func (db *BeckDB) Get(key string) ([]byte, error) {
	db.mu.Lock()
	defer db.mu.Unlock()

	if !db.opened {
		return nil, ErrDatabaseNotOpen
	}

	// retrieve header from keydir
	header := db.keyDir.get(key)
	if header == nil {
		return nil, ErrKeyNotFound
	}

	// retrieve value from datadir
	var df *datafile

	if header.fileID == db.activeIndex {
		df = db.activeDatafile
	} else {
		df = db.oldDataFiles[header.fileID]
	}

	if df == nil {
		return nil, ErrInvalidKey
	}

	val, err := df.read(header.recordPosition, header.recordSize)
	if err != nil {
		return nil, err
	}
	return val, nil
}

// Put stores a key and value to the datastore. It replaces the value if it already exists
func (db *BeckDB) Put(key string, val []byte) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if !db.opened {
		return ErrDatabaseNotOpen
	}

	if err := validateEntry(key, val); err != nil {
		return err
	}
	// append to datastore then write to keydir
	size, offset, err := db.activeDatafile.append(key, val)
	if err != nil {
		return err
	}

	db.keyDir.put(key, db.activeIndex, size, offset)
	return nil
}

// Delete removes a record by key from a the datastore. An error is returned if the key is not found
func (db *BeckDB) Delete(key string) error {
	db.mu.Lock()
	defer db.mu.Unlock()

	if !db.opened {
		return ErrDatabaseNotOpen
	}

	// check if val exists
	if header := db.keyDir.get(key); header == nil {
		return ErrKeyNotFound
	}

	// append tombstone entry to datastore then remove from keydir
	if _, _, err := db.activeDatafile.append(key, tombstoneVal); err != nil {
		return err
	}

	db.keyDir.delete(key)
	return nil
}

// ListKeys returns a list of all the keys in the datastore
func (db *BeckDB) ListKeys() []string {
	// rw lock since keydir remains same throughout
	db.mu.RLock()
	defer db.mu.RUnlock()

	return db.keyDir.listKeys()
}

// Sync flushes all buffered writes to disk. It performs an fsync on the active datafile
func (db *BeckDB) Sync() error {
	db.mu.Lock()
	defer db.mu.Unlock()
	return db.activeDatafile.sync()
}

// Close shutdowns the application and mark the current active-file as old
func (db *BeckDB) Close() error {
	// check state and signal workers to stop
	db.mu.Lock()
	if !db.opened {
		db.mu.Unlock()
		return nil
	}
	db.opened = false

	select {
	// channel closed
	case <-db.stopCh:
	default:
		close(db.stopCh)
	}
	db.mu.Unlock()

	// wait for workers to complete shutdown
	db.wg.Wait()

	db.mu.Lock()
	defer db.mu.Unlock()

	// close active datafile and all old file
	if err := db.activeDatafile.close(); err != nil {
		return fmt.Errorf("failed to close active datafile: %w", err)
	}

	for _, df := range db.oldDataFiles {
		if err := df.close(); err != nil {
			return fmt.Errorf("failed to close old datafile: %w", err)
		}
	}
	return nil
}

// runMerge is the background worker that periodically merges old datafiles
func (db *BeckDB) runMerge() {
	defer db.wg.Done()
	ticker := time.NewTicker(db.cfg.MergeInterval)
	defer ticker.Stop()

	for {
		select {
		case <-db.stopCh:
			return
		case <-ticker.C:
			if err := db.Compact(); err != nil {
				// silently swallow error
			}
		}
	}
}

// Merge starts the merge background loop to merge all old datafiles
func (db *BeckDB) Merge() {
	db.runMerge()
}

// Iterate yields a generator to process each live key-value pair and stops on error
func (db *BeckDB) Iterate(fn func(key string, val []byte) error) error {
	keys := db.ListKeys()

	// process live keys
	for _, key := range keys {
		val, err := db.Get(key)
		if err != nil {
			// key deleted so we skip
			if err == ErrKeyNotFound || err == ErrInvalidKey {
				continue
			}
			return fmt.Errorf("iterator error (%v): %w", key, err)
		}

		// yield result
		if err := fn(key, val); err != nil {
			return err
		}
	}

	return nil
}

// Reset closes all open datafiles, wipes the entire data directory and reopens a fresh store
func (db *BeckDB) Reset() error {
	// check state and signal workers to stop
	db.mu.Lock()
	if !db.opened {
		db.mu.Unlock()
		return nil
	}

	select {
	// channel closed
	case <-db.stopCh:
	default:
		close(db.stopCh)
	}
	db.mu.Unlock()

	// wait for workers to complete shutdown
	db.wg.Wait()

	// wipe store and recreate
	db.mu.Lock()
	defer db.mu.Unlock()

	// close all datafiles
	if err := db.activeDatafile.close(); err != nil {
		return fmt.Errorf("failed to close active datafile during reset: %w", err)
	}
	for _, datafile := range db.oldDataFiles {
		if err := datafile.close(); err != nil {
			return fmt.Errorf("failed to close old datafile during reset: %w", err)
		}
	}

	// remove data and hint files
	entries, err := os.ReadDir(db.cfg.DataDir)
	if err != nil {
		return fmt.Errorf("failed to read data directory during reset: %w", err)
	}
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}

		extension := filepath.Ext(entry.Name())
		if extension != datafileExt && extension != hintFileExt && extension != mergedFileExt {
			continue
		}

		if err := os.Remove(filepath.Join(db.cfg.DataDir, entry.Name())); err != nil {
			return fmt.Errorf("failed to remove file during reset: %w", err)
		}
	}

	// reset db state
	db.keyDir = NewKeyDir()
	db.oldDataFiles = make(map[int]*datafile)
	db.activeIndex = 1

	// open fresh datafile
	activePath := getDatafilePath(db.cfg.DataDir, db.activeIndex)
	db.activeDatafile, err = NewDatafile(activePath, false, db.cfg.SyncOnWrite, db.cfg.SyncInterval)
	if err != nil {
		return fmt.Errorf("failed to open active datafile during reset: %w", err)
	}

	// restart background workers
	db.stopCh = make(chan struct{})
	db.wg.Add(2)
	go db.runMerge()
	go db.runTrackActiveDatafile()

	return nil
}

// runTrackActiveDatafile monitors the active datafile to ensure it has not crossed the file limit
func (db *BeckDB) runTrackActiveDatafile() {
	defer db.wg.Done()
	ticker := time.NewTicker(db.cfg.TrackActiveDatafileInterval)
	defer ticker.Stop()
	maxWaitInterval := 10 * time.Minute

	for {
		select {
		case <-db.stopCh:
			return
		case <-ticker.C:
			if !db.RotateActiveDatafile() {
				ticker.Reset(min(2*db.cfg.TrackActiveDatafileInterval, maxWaitInterval))
			}
		}
	}
}
