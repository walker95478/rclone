package drive

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"mime"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strings"
	stdsync "sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/rclone/rclone/backend/local"
	"github.com/rclone/rclone/fs"
	"github.com/rclone/rclone/fs/filter"
	"github.com/rclone/rclone/fs/fserrors"
	"github.com/rclone/rclone/fs/hash"
	"github.com/rclone/rclone/fs/operations"
	"github.com/rclone/rclone/fs/sync"
	"github.com/rclone/rclone/fstest"
	"github.com/rclone/rclone/fstest/fstests"
	"github.com/rclone/rclone/lib/dircache"
	"github.com/rclone/rclone/lib/pacer"
	"github.com/rclone/rclone/lib/random"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/drive/v3"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/option"
)

func newPermissionTestFs(t *testing.T, handler http.Handler) *Fs {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	service, err := drive.NewService(
		context.Background(),
		option.WithHTTPClient(server.Client()),
		option.WithEndpoint(server.URL+"/"),
	)
	require.NoError(t, err)
	return &Fs{
		svc:           service,
		pacer:         fs.NewPacer(context.Background(), pacer.NewGoogleDrive()),
		permissionsMu: new(stdsync.Mutex),
		permissions:   make(map[string]*drive.Permission),
	}
}

func TestInternalGetPermissionConcurrent(t *testing.T) {
	const requestCount = 2
	arrived := make(chan string, requestCount)
	release := make(chan struct{})
	var releaseOnce stdsync.Once
	releaseRequests := func() {
		releaseOnce.Do(func() { close(release) })
	}
	defer releaseRequests()

	f := newPermissionTestFs(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		permissionID := path.Base(r.URL.Path)
		arrived <- permissionID
		<-release
		w.Header().Set("Content-Type", "application/json")
		_, err := fmt.Fprintf(w, `{"id":%q,"role":"reader","type":"user"}`, permissionID)
		assert.NoError(t, err)
	}))

	type permissionResult struct {
		permission *drive.Permission
		inherited  bool
		err        error
	}
	results := make(chan permissionResult, requestCount)
	permissionIDs := []string{"permission-1", "permission-2"}
	for _, permissionID := range permissionIDs {
		go func() {
			permission, inherited, err := f.getPermission(context.Background(), "file-id", permissionID, false)
			results <- permissionResult{permission: permission, inherited: inherited, err: err}
		}()
	}

	arrivedIDs := make(map[string]bool, requestCount)
	timer := time.NewTimer(time.Second)
	defer timer.Stop()
	for len(arrivedIDs) < requestCount {
		select {
		case permissionID := <-arrived:
			arrivedIDs[permissionID] = true
		case <-timer.C:
			releaseRequests()
			t.Fatalf("timed out waiting for concurrent permission requests: got %d of %d", len(arrivedIDs), requestCount)
		}
	}
	releaseRequests()

	assert.Equal(t, map[string]bool{"permission-1": true, "permission-2": true}, arrivedIDs)
	returnedIDs := make(map[string]bool, requestCount)
	for range requestCount {
		result := <-results
		require.NoError(t, result.err)
		require.NotNil(t, result.permission)
		assert.False(t, result.inherited)
		returnedIDs[result.permission.Id] = true
	}
	assert.Equal(t, arrivedIDs, returnedIDs)
}

func TestInternalGetPermissionCacheHit(t *testing.T) {
	var requests atomic.Int32
	f := newPermissionTestFs(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		permissionID := path.Base(r.URL.Path)
		w.Header().Set("Content-Type", "application/json")
		_, err := fmt.Fprintf(w, `{"id":%q,"role":"reader","type":"user"}`, permissionID)
		assert.NoError(t, err)
	}))

	first, inherited, err := f.getPermission(context.Background(), "file-id", "permission-1", true)
	require.NoError(t, err)
	assert.False(t, inherited)
	second, inherited, err := f.getPermission(context.Background(), "file-id", "permission-1", true)
	require.NoError(t, err)
	assert.False(t, inherited)

	assert.Same(t, first, second)
	assert.Equal(t, int32(1), requests.Load())
}

func TestDriveScopes(t *testing.T) {
	for _, test := range []struct {
		in       string
		want     []string
		wantFlag bool
	}{
		{"", []string{
			"https://www.googleapis.com/auth/drive",
		}, false},
		{" drive.file , drive.readonly", []string{
			"https://www.googleapis.com/auth/drive.file",
			"https://www.googleapis.com/auth/drive.readonly",
		}, false},
		{" drive.file , drive.appfolder", []string{
			"https://www.googleapis.com/auth/drive.file",
			"https://www.googleapis.com/auth/drive.appfolder",
		}, true},
	} {
		got := driveScopes(test.in)
		assert.Equal(t, test.want, got, test.in)
		gotFlag := driveScopesContainsAppFolder(got)
		assert.Equal(t, test.wantFlag, gotFlag, test.in)
	}
}

/*
var additionalMimeTypes = map[string]string{
	"application/vnd.ms-excel.sheet.macroenabled.12":                          ".xlsm",
	"application/vnd.ms-excel.template.macroenabled.12":                       ".xltm",
	"application/vnd.ms-powerpoint.presentation.macroenabled.12":              ".pptm",
	"application/vnd.ms-powerpoint.slideshow.macroenabled.12":                 ".ppsm",
	"application/vnd.ms-powerpoint.template.macroenabled.12":                  ".potm",
	"application/vnd.ms-powerpoint":                                           ".ppt",
	"application/vnd.ms-word.document.macroenabled.12":                        ".docm",
	"application/vnd.ms-word.template.macroenabled.12":                        ".dotm",
	"application/vnd.openxmlformats-officedocument.presentationml.template":   ".potx",
	"application/vnd.openxmlformats-officedocument.spreadsheetml.template":    ".xltx",
	"application/vnd.openxmlformats-officedocument.wordprocessingml.template": ".dotx",
	"application/vnd.sun.xml.writer":                                          ".sxw",
	"text/richtext":                                                           ".rtf",
}
*/

// Load the example export formats into exportFormats for testing
func TestInternalLoadExampleFormats(t *testing.T) {
	fetchFormatsOnce.Do(func() {})
	buf, err := os.ReadFile(filepath.FromSlash("test/about.json"))
	var about struct {
		ExportFormats map[string][]string `json:"exportFormats,omitempty"`
		ImportFormats map[string][]string `json:"importFormats,omitempty"`
	}
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(buf, &about))
	_exportFormats = fixMimeTypeMap(about.ExportFormats)
	_importFormats = fixMimeTypeMap(about.ImportFormats)
}

func TestInternalParseExtensions(t *testing.T) {
	for _, test := range []struct {
		in      string
		want    []string
		wantErr error
	}{
		{"doc", []string{".doc"}, nil},
		{" docx ,XLSX, 	pptx,svg,md", []string{".docx", ".xlsx", ".pptx", ".svg", ".md"}, nil},
		{"docx,svg,Docx", []string{".docx", ".svg"}, nil},
		{"docx,potato,docx", []string{".docx"}, errors.New(`couldn't find MIME type for extension ".potato"`)},
	} {
		extensions, _, gotErr := parseExtensions(test.in)
		if test.wantErr == nil {
			assert.NoError(t, gotErr)
		} else {
			assert.EqualError(t, gotErr, test.wantErr.Error())
		}
		assert.Equal(t, test.want, extensions)
	}

	// Test it is appending
	extensions, _, gotErr := parseExtensions("docx,svg", "docx,svg,xlsx")
	assert.NoError(t, gotErr)
	assert.Equal(t, []string{".docx", ".svg", ".xlsx"}, extensions)
}

func TestInternalFindExportFormat(t *testing.T) {
	ctx := context.Background()
	item := &drive.File{
		Name:     "file",
		MimeType: "application/vnd.google-apps.document",
	}
	for _, test := range []struct {
		extensions    []string
		wantExtension string
		wantMimeType  string
	}{
		{[]string{}, "", ""},
		{[]string{".pdf"}, ".pdf", "application/pdf"},
		{[]string{".pdf", ".rtf", ".xls"}, ".pdf", "application/pdf"},
		{[]string{".xls", ".rtf", ".pdf"}, ".rtf", "application/rtf"},
		{[]string{".xls", ".csv", ".svg"}, "", ""},
	} {
		f := new(Fs)
		f.exportExtensions = test.extensions
		gotExtension, gotFilename, gotMimeType, gotIsDocument := f.findExportFormat(ctx, item)
		assert.Equal(t, test.wantExtension, gotExtension)
		if test.wantExtension != "" {
			assert.Equal(t, item.Name+gotExtension, gotFilename)
		} else {
			assert.Equal(t, "", gotFilename)
		}
		assert.Equal(t, test.wantMimeType, gotMimeType)
		assert.Equal(t, true, gotIsDocument)
	}
}

func TestShortcutLoop(t *testing.T) {
	f := &Fs{}
	f.dirCache = dircache.New("", "root", f)
	// root is FolderX with ID "X"
	f.dirCache.Put("", "X")
	// a real subfolder
	f.dirCache.Put("sub", "sub-id")
	// a nested subfolder reached via a shortcut, composite ID
	f.dirCache.Put("sub/nested", joinID("nested-id", "shortcut-id"))

	for _, test := range []struct {
		name     string
		remote   string
		targetID string
		want     bool
	}{
		{"shortcut to the root itself", "loop", "X", true},
		{"shortcut to the parent", "sub/loop", "sub-id", true},
		{"shortcut to a grandparent", "sub/nested/loop", "X", true},
		{"shortcut to a composite ancestor", "sub/nested/loop", "nested-id", true},
		{"shortcut to an unrelated folder", "sub/loop", "other-id", false},
		{"shortcut to a sibling", "sub/loop", "sub-id2", false},
	} {
		got := f.shortcutLoop(test.remote, test.targetID)
		assert.Equal(t, test.want, got, test.name)
	}
}

func TestMimeTypesToExtension(t *testing.T) {
	for mimeType, extension := range _mimeTypeToExtension {
		extensions, err := mime.ExtensionsByType(mimeType)
		assert.NoError(t, err)
		assert.Contains(t, extensions, extension)
	}
}

func TestExtensionToMimeType(t *testing.T) {
	for mimeType, extension := range _mimeTypeToExtension {
		gotMimeType := mime.TypeByExtension(extension)
		mediatype, _, err := mime.ParseMediaType(gotMimeType)
		assert.NoError(t, err)
		assert.Equal(t, mimeType, mediatype)
	}
}

func TestExtensionsForExportFormats(t *testing.T) {
	if _exportFormats == nil {
		t.Error("exportFormats == nil")
	}
	for fromMT, toMTs := range _exportFormats {
		for _, toMT := range toMTs {
			if !isInternalMimeType(toMT) {
				extensions, err := mime.ExtensionsByType(toMT)
				assert.NoError(t, err, "invalid MIME type %q", toMT)
				assert.NotEmpty(t, extensions, "No extension found for %q (from: %q)", fromMT, toMT)
			}
		}
	}
}

func TestExtensionsForImportFormats(t *testing.T) {
	t.Skip()
	if _importFormats == nil {
		t.Error("_importFormats == nil")
	}
	for fromMT := range _importFormats {
		if !isInternalMimeType(fromMT) {
			extensions, err := mime.ExtensionsByType(fromMT)
			assert.NoError(t, err, "invalid MIME type %q", fromMT)
			assert.NotEmpty(t, extensions, "No extension found for %q", fromMT)
		}
	}
}

func (f *Fs) InternalTestShouldRetry(t *testing.T) {
	ctx := context.Background()
	gatewayTimeout := googleapi.Error{
		Code: 503,
	}
	timeoutRetry, timeoutError := f.shouldRetry(ctx, &gatewayTimeout)
	assert.True(t, timeoutRetry)
	assert.Equal(t, &gatewayTimeout, timeoutError)
	generic403 := googleapi.Error{
		Code: 403,
	}
	rLEItem := googleapi.ErrorItem{
		Reason:  "rateLimitExceeded",
		Message: "User rate limit exceeded.",
	}
	generic403.Errors = append(generic403.Errors, rLEItem)
	oldStopUpload := f.opt.StopOnUploadLimit
	oldStopDownload := f.opt.StopOnDownloadLimit
	f.opt.StopOnUploadLimit = true
	f.opt.StopOnDownloadLimit = true
	defer func() {
		f.opt.StopOnUploadLimit = oldStopUpload
		f.opt.StopOnDownloadLimit = oldStopDownload
	}()
	expectedRLError := fserrors.FatalError(&generic403)
	rateLimitRetry, rateLimitErr := f.shouldRetry(ctx, &generic403)
	assert.False(t, rateLimitRetry)
	assert.Equal(t, rateLimitErr, expectedRLError)
	dQEItem := googleapi.ErrorItem{
		Reason: "downloadQuotaExceeded",
	}
	generic403.Errors[0] = dQEItem
	expectedDQError := fserrors.FatalError(&generic403)
	downloadQuotaRetry, downloadQuotaError := f.shouldRetry(ctx, &generic403)
	assert.False(t, downloadQuotaRetry)
	assert.Equal(t, downloadQuotaError, expectedDQError)
	tDFLEItem := googleapi.ErrorItem{
		Reason: "teamDriveFileLimitExceeded",
	}
	generic403.Errors[0] = tDFLEItem
	expectedTDFLError := fserrors.FatalError(&generic403)
	teamDriveFileLimitRetry, teamDriveFileLimitError := f.shouldRetry(ctx, &generic403)
	assert.False(t, teamDriveFileLimitRetry)
	assert.Equal(t, teamDriveFileLimitError, expectedTDFLError)
	qEItem := googleapi.ErrorItem{
		Reason: "quotaExceeded",
	}
	generic403.Errors[0] = qEItem
	expectedQuotaError := fserrors.FatalError(&generic403)
	quotaExceededRetry, quotaExceededError := f.shouldRetry(ctx, &generic403)
	assert.False(t, quotaExceededRetry)
	assert.Equal(t, quotaExceededError, expectedQuotaError)

	sqEItem := googleapi.ErrorItem{
		Reason: "storageQuotaExceeded",
	}
	generic403.Errors[0] = sqEItem
	expectedStorageQuotaError := fserrors.FatalError(&generic403)
	storageQuotaExceededRetry, storageQuotaExceededError := f.shouldRetry(ctx, &generic403)
	assert.False(t, storageQuotaExceededRetry)
	assert.Equal(t, storageQuotaExceededError, expectedStorageQuotaError)
}

func (f *Fs) InternalTestDocumentImport(t *testing.T) {
	oldAllow := f.opt.AllowImportNameChange
	f.opt.AllowImportNameChange = true
	defer func() {
		f.opt.AllowImportNameChange = oldAllow
	}()

	testFilesPath, err := filepath.Abs(filepath.FromSlash("test/files"))
	require.NoError(t, err)

	testFilesFs, err := fs.NewFs(context.Background(), testFilesPath)
	require.NoError(t, err)

	_, f.importMimeTypes, err = parseExtensions("odt,ods,doc")
	require.NoError(t, err)

	err = operations.CopyFile(context.Background(), f, testFilesFs, "example2.doc", "example2.doc")
	require.NoError(t, err)
}

func (f *Fs) InternalTestDocumentUpdate(t *testing.T) {
	testFilesPath, err := filepath.Abs(filepath.FromSlash("test/files"))
	require.NoError(t, err)

	testFilesFs, err := fs.NewFs(context.Background(), testFilesPath)
	require.NoError(t, err)

	_, f.importMimeTypes, err = parseExtensions("odt,ods,doc")
	require.NoError(t, err)

	err = operations.CopyFile(context.Background(), f, testFilesFs, "example2.xlsx", "example1.ods")
	require.NoError(t, err)
}

func (f *Fs) InternalTestDocumentExport(t *testing.T) {
	var buf bytes.Buffer
	var err error

	f.exportExtensions, _, err = parseExtensions("txt")
	require.NoError(t, err)

	obj, err := f.NewObject(context.Background(), "example2.txt")
	require.NoError(t, err)

	rc, err := obj.Open(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, rc.Close()) }()

	_, err = io.Copy(&buf, rc)
	require.NoError(t, err)
	text := buf.String()

	for _, excerpt := range []string{
		"Lorem ipsum dolor sit amet, consectetur",
		"porta at ultrices in, consectetur at augue.",
	} {
		require.Contains(t, text, excerpt)
	}
}

func (f *Fs) InternalTestDocumentLink(t *testing.T) {
	var buf bytes.Buffer
	var err error

	f.exportExtensions, _, err = parseExtensions("link.html")
	require.NoError(t, err)

	obj, err := f.NewObject(context.Background(), "example2.link.html")
	require.NoError(t, err)

	rc, err := obj.Open(context.Background())
	require.NoError(t, err)
	defer func() { require.NoError(t, rc.Close()) }()

	_, err = io.Copy(&buf, rc)
	require.NoError(t, err)
	text := buf.String()

	require.True(t, strings.HasPrefix(text, "<html>"))
	require.True(t, strings.HasSuffix(text, "</html>\n"))
	for _, excerpt := range []string{
		`<meta http-equiv="refresh"`,
		`Loading <a href="`,
	} {
		require.Contains(t, text, excerpt)
	}
}

const (
	// from fstest/fstests/fstests.go
	existingDir    = "hello? sausage"
	existingFile   = `hello? sausage/êé/Hello, 世界/ " ' @ < > & ? + ≠/z.txt`
	existingSubDir = "êé"
)

// TestIntegration/FsMkdir/FsPutFiles/Internal/Shortcuts
func (f *Fs) InternalTestShortcuts(t *testing.T) {
	ctx := context.Background()
	srcObj, err := f.NewObject(ctx, existingFile)
	require.NoError(t, err)
	srcHash, err := srcObj.Hash(ctx, hash.MD5)
	require.NoError(t, err)
	assert.NotEqual(t, "", srcHash)
	t.Run("Errors", func(t *testing.T) {
		_, err := f.makeShortcut(ctx, "", f, "")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "can't be root")

		_, err = f.makeShortcut(ctx, "notfound", f, "dst")
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "can't find source")

		_, err = f.makeShortcut(ctx, existingFile, f, existingFile)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not overwriting")
		assert.Contains(t, err.Error(), "existing file")

		_, err = f.makeShortcut(ctx, existingFile, f, existingDir)
		assert.Error(t, err)
		assert.Contains(t, err.Error(), "not overwriting")
		assert.Contains(t, err.Error(), "existing directory")
	})
	t.Run("File", func(t *testing.T) {
		dstObj, err := f.makeShortcut(ctx, existingFile, f, "shortcut.txt")
		require.NoError(t, err)
		require.NotNil(t, dstObj)
		assert.Equal(t, "shortcut.txt", dstObj.Remote())
		dstHash, err := dstObj.Hash(ctx, hash.MD5)
		require.NoError(t, err)
		assert.Equal(t, srcHash, dstHash)
		require.NoError(t, dstObj.Remove(ctx))
	})
	t.Run("Dir", func(t *testing.T) {
		dstObj, err := f.makeShortcut(ctx, existingDir, f, "shortcutdir")
		require.NoError(t, err)
		require.Nil(t, dstObj)
		entries, err := f.List(ctx, "shortcutdir")
		require.NoError(t, err)
		require.Equal(t, 1, len(entries))
		require.Equal(t, "shortcutdir/"+existingSubDir, entries[0].Remote())
		require.NoError(t, f.Rmdir(ctx, "shortcutdir"))
	})
	t.Run("Command", func(t *testing.T) {
		_, err := f.Command(ctx, "shortcut", []string{"one"}, nil)
		require.Error(t, err)
		require.Contains(t, err.Error(), "need exactly 2 arguments")

		_, err = f.Command(ctx, "shortcut", []string{"one", "two"}, map[string]string{
			"target": "doesnotexistremote:",
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "couldn't find target")

		_, err = f.Command(ctx, "shortcut", []string{"one", "two"}, map[string]string{
			"target": ".",
		})
		require.Error(t, err)
		require.Contains(t, err.Error(), "target is not a drive backend")

		dstObjI, err := f.Command(ctx, "shortcut", []string{existingFile, "shortcut2.txt"}, map[string]string{
			"target": fs.ConfigString(f),
		})
		require.NoError(t, err)
		dstObj := dstObjI.(*Object)
		assert.Equal(t, "shortcut2.txt", dstObj.Remote())
		dstHash, err := dstObj.Hash(ctx, hash.MD5)
		require.NoError(t, err)
		assert.Equal(t, srcHash, dstHash)
		require.NoError(t, dstObj.Remove(ctx))

		dstObjI, err = f.Command(ctx, "shortcut", []string{existingFile, "shortcut3.txt"}, nil)
		require.NoError(t, err)
		dstObj = dstObjI.(*Object)
		assert.Equal(t, "shortcut3.txt", dstObj.Remote())
		dstHash, err = dstObj.Hash(ctx, hash.MD5)
		require.NoError(t, err)
		assert.Equal(t, srcHash, dstHash)
		require.NoError(t, dstObj.Remove(ctx))
	})
}

// TestIntegration/FsMkdir/FsPutFiles/Internal/UnTrash
func (f *Fs) InternalTestUnTrash(t *testing.T) {
	ctx := context.Background()

	// Make some objects, one in a subdir
	contents := random.String(100)
	file1 := fstest.NewItem("trashDir/toBeTrashed", contents, time.Now())
	obj1 := fstests.PutTestContents(ctx, t, f, &file1, contents, false)
	file2 := fstest.NewItem("trashDir/subdir/toBeTrashed", contents, time.Now())
	_ = fstests.PutTestContents(ctx, t, f, &file2, contents, false)

	// Check objects
	checkObjects := func() {
		fstest.CheckListingWithRoot(t, f, "trashDir", []fstest.Item{
			file1,
			file2,
		}, []string{
			"trashDir/subdir",
		}, f.Precision())
	}
	checkObjects()

	// Make sure we are using the trash
	require.Equal(t, true, f.opt.UseTrash)

	// Remove the object and the dir
	require.NoError(t, obj1.Remove(ctx))
	require.NoError(t, f.Purge(ctx, "trashDir/subdir"))

	// Check objects gone
	fstest.CheckListingWithRoot(t, f, "trashDir", []fstest.Item{}, []string{}, f.Precision())

	// Restore the object and directory
	r, err := f.unTrashDir(ctx, "trashDir", true)
	require.NoError(t, err)
	assert.Equal(t, unTrashResult{Errors: 0, Untrashed: 2}, r)

	// Check objects restored
	checkObjects()

	// Remove the test dir
	require.NoError(t, f.Purge(ctx, "trashDir"))
}

// TestIntegration/FsMkdir/FsPutFiles/Internal/CopyOrMoveID
func (f *Fs) InternalTestCopyOrMoveID(t *testing.T) {
	ctx := context.Background()
	obj, err := f.NewObject(ctx, existingFile)
	require.NoError(t, err)
	o := obj.(*Object)

	dir := t.TempDir()

	checkFile := func(name string) {
		filePath := filepath.Join(dir, name)
		fi, err := os.Stat(filePath)
		require.NoError(t, err)
		assert.Equal(t, int64(100), fi.Size())
		err = os.Remove(filePath)
		require.NoError(t, err)
	}

	t.Run("BadID", func(t *testing.T) {
		err = f.copyOrMoveID(ctx, "moveid", "ID-NOT-FOUND", dir+"/")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "couldn't find id")
	})

	t.Run("Directory", func(t *testing.T) {
		rootID, err := f.dirCache.RootID(ctx, false)
		require.NoError(t, err)
		err = f.copyOrMoveID(ctx, "moveid", rootID, dir+"/")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "can't moveid directory")
	})

	t.Run("MoveWithoutDestName", func(t *testing.T) {
		err = f.copyOrMoveID(ctx, "moveid", o.id, dir+"/")
		require.NoError(t, err)
		checkFile(path.Base(existingFile))
	})

	t.Run("CopyWithoutDestName", func(t *testing.T) {
		err = f.copyOrMoveID(ctx, "copyid", o.id, dir+"/")
		require.NoError(t, err)
		checkFile(path.Base(existingFile))
	})

	t.Run("MoveWithDestName", func(t *testing.T) {
		err = f.copyOrMoveID(ctx, "moveid", o.id, dir+"/potato.txt")
		require.NoError(t, err)
		checkFile("potato.txt")
	})

	t.Run("CopyWithDestName", func(t *testing.T) {
		err = f.copyOrMoveID(ctx, "copyid", o.id, dir+"/potato.txt")
		require.NoError(t, err)
		checkFile("potato.txt")
	})
}

// TestIntegration/FsMkdir/FsPutFiles/Internal/Query
func (f *Fs) InternalTestQuery(t *testing.T) {
	ctx := context.Background()
	var err error
	t.Run("BadQuery", func(t *testing.T) {
		_, err = f.query(ctx, "this is a bad query")
		require.Error(t, err)
		assert.Contains(t, err.Error(), "failed to execute query")
	})

	t.Run("NoMatch", func(t *testing.T) {
		results, err := f.query(ctx, fmt.Sprintf("name='%s' and name!='%s'", existingSubDir, existingSubDir))
		require.NoError(t, err)
		assert.Len(t, results, 0)
	})

	t.Run("GoodQuery", func(t *testing.T) {
		pathSegments := strings.Split(existingFile, "/")
		var parent string
		for _, item := range pathSegments {
			// the file name contains ' characters which must be escaped
			escapedItem := f.opt.Enc.FromStandardName(item)
			escapedItem = strings.ReplaceAll(escapedItem, `\`, `\\`)
			escapedItem = strings.ReplaceAll(escapedItem, `'`, `\'`)

			results, err := f.query(ctx, fmt.Sprintf("%strashed=false and name='%s'", parent, escapedItem))
			require.NoError(t, err)
			require.True(t, len(results) > 0)
			for _, result := range results {
				assert.True(t, len(result.Id) > 0)
				assert.Equal(t, result.Name, item)
			}
			parent = fmt.Sprintf("'%s' in parents and ", results[0].Id)
		}
	})
}

// TestIntegration/FsMkdir/FsPutFiles/Internal/AgeQuery
func (f *Fs) InternalTestAgeQuery(t *testing.T) {
	// Check set up for filtering
	assert.True(t, f.Features().FilterAware)

	opt := &filter.Options{}
	err := opt.MaxAge.Set("1h")
	assert.NoError(t, err)
	flt, err := filter.NewFilter(opt)
	assert.NoError(t, err)

	defCtx := context.Background()
	fltCtx := filter.ReplaceConfig(defCtx, flt)

	testCtx1 := fltCtx
	testCtx2 := filter.SetUseFilter(testCtx1, true)
	testCtx3, testCancel := context.WithCancel(testCtx2)
	testCtx4 := filter.SetUseFilter(testCtx3, false)
	testCancel()
	assert.False(t, filter.GetUseFilter(testCtx1))
	assert.True(t, filter.GetUseFilter(testCtx2))
	assert.True(t, filter.GetUseFilter(testCtx3))
	assert.False(t, filter.GetUseFilter(testCtx4))

	subRemote := fmt.Sprintf("%s:%s/%s", f.Name(), f.Root(), "agequery-testdir")
	subFsResult, err := fs.NewFs(defCtx, subRemote)
	require.NoError(t, err)
	subFs, isDriveFs := subFsResult.(*Fs)
	require.True(t, isDriveFs)

	tempDir1 := t.TempDir()
	tempFs1, err := fs.NewFs(defCtx, tempDir1)
	require.NoError(t, err)

	tempDir2 := t.TempDir()
	tempFs2, err := fs.NewFs(defCtx, tempDir2)
	require.NoError(t, err)

	file1 := fstest.Item{ModTime: time.Now(), Path: "agequery.txt"}
	_ = fstests.PutTestContents(defCtx, t, tempFs1, &file1, "abcxyz", true)

	// validate sync/copy
	const timeQuery = "(modifiedTime >= '"

	assert.NoError(t, sync.CopyDir(defCtx, subFs, tempFs1, false))
	assert.NotContains(t, subFs.lastQuery, timeQuery)

	assert.NoError(t, sync.CopyDir(fltCtx, subFs, tempFs1, false))
	assert.Contains(t, subFs.lastQuery, timeQuery)

	assert.NoError(t, sync.CopyDir(fltCtx, tempFs2, subFs, false))
	assert.Contains(t, subFs.lastQuery, timeQuery)

	assert.NoError(t, sync.CopyDir(defCtx, tempFs2, subFs, false))
	assert.NotContains(t, subFs.lastQuery, timeQuery)

	// validate list/walk
	devNull, errOpen := os.OpenFile(os.DevNull, os.O_WRONLY, 0)
	require.NoError(t, errOpen)
	defer func() {
		_ = devNull.Close()
	}()

	assert.NoError(t, operations.List(defCtx, subFs, devNull))
	assert.NotContains(t, subFs.lastQuery, timeQuery)

	assert.NoError(t, operations.List(fltCtx, subFs, devNull))
	assert.Contains(t, subFs.lastQuery, timeQuery)
}

// TestIntegration/FsMkdir/FsPutFiles/Internal/SingleQuoteFolder
func (f *Fs) InternalTestSingleQuoteFolder(t *testing.T) {
	ctx := context.Background()

	// Test various folder names containing single quotes
	for _, name := range []string{
		"'",
		"''",
		"'a'",
		"it's a test",
	} {
		t.Run(name, func(t *testing.T) {
			dir := "singleQuoteTest/" + name
			err := f.Mkdir(ctx, dir)
			require.NoError(t, err)
			defer func() {
				err := f.Rmdir(ctx, dir)
				assert.NoError(t, err)
			}()

			entries, err := f.List(ctx, "singleQuoteTest")
			require.NoError(t, err)

			found := false
			for _, entry := range entries {
				if entry.Remote() == dir {
					found = true
					break
				}
			}
			assert.True(t, found, "directory %q not found in listing", name)
		})
	}

	err := f.Rmdir(ctx, "singleQuoteTest")
	assert.NoError(t, err)
}

// TestIntegration/FsMkdir/FsPutFiles/Internal/MoveDuplicateParent
//
// Check that moving a file removes it from its real parent even when there
// are two directories with the same name and the directory cache resolves the
// path to the wrong duplicate. Otherwise the file ends up with two parents
// which fails on shared drives with a teamDrivesParentLimit error (#9472).
func (f *Fs) InternalTestMoveDuplicateParent(t *testing.T) {
	ctx := context.Background()
	if f.Features().Move == nil {
		t.Skip("Move not supported")
	}

	rootID, err := f.dirCache.RootID(ctx, false)
	require.NoError(t, err)

	const dupName = "dup9472"
	const dstName = "dst9472"
	const fileName = "michael.txt"

	// Create the first "dup9472" directory - this is the one the directory
	// cache will resolve the path to.
	dirA, err := f.createDir(ctx, rootID, dupName, nil)
	require.NoError(t, err)
	f.dirCache.Put(dupName, dirA.Id)

	// Create a second directory with the SAME name and parent: a duplicate
	// the directory cache does not know about.
	dirB, err := f.createDir(ctx, rootID, dupName, nil)
	require.NoError(t, err)

	// Destination directory
	dirDst, err := f.createDir(ctx, rootID, dstName, nil)
	require.NoError(t, err)

	defer func() {
		_ = f.delete(ctx, dirA.Id, false)
		_ = f.delete(ctx, dirB.Id, false)
		_ = f.delete(ctx, dirDst.Id, false)
		f.dirCache.Flush()
	}()

	// Upload a file directly into dirB (the duplicate the cache doesn't know).
	createInfo := &drive.File{
		Name:    fileName,
		Parents: []string{dirB.Id},
	}
	var fileInfo *drive.File
	err = f.pacer.Call(func() (bool, error) {
		fileInfo, err = f.svc.Files.Create(createInfo).
			Media(strings.NewReader("9472 duplicate parent test")).
			Fields(f.getFileFields(ctx)).
			SupportsAllDrives(true).
			Context(ctx).Do()
		return f.shouldRetry(ctx, err)
	})
	require.NoError(t, err)
	require.Equal(t, []string{dirB.Id}, fileInfo.Parents)

	// Sanity check: the directory cache resolves the path to dirA, not the
	// dirB the file actually lives in.
	gotDirID, err := f.dirCache.FindDir(ctx, dupName, false)
	require.NoError(t, err)
	require.Equal(t, dirA.Id, gotDirID, "directory cache should resolve to the wrong duplicate")

	// Build the source object pointing at the file in dirB and move it.
	srcObj, err := f.newObjectWithInfo(ctx, dupName+"/"+fileName, fileInfo)
	require.NoError(t, err)

	dstObj, err := f.Move(ctx, srcObj, dstName+"/"+fileName)
	require.NoError(t, err)

	// The moved file must have exactly one parent: the destination.
	movedInfo, err := f.getFile(ctx, dstObj.(fs.IDer).ID(), "id,parents")
	require.NoError(t, err)
	assert.Equal(t, []string{dirDst.Id}, movedInfo.Parents)
}

func (f *Fs) InternalTest(t *testing.T) {
	// These tests all depend on each other so run them as nested tests
	t.Run("DocumentImport", func(t *testing.T) {
		f.InternalTestDocumentImport(t)
		t.Run("DocumentUpdate", func(t *testing.T) {
			f.InternalTestDocumentUpdate(t)
			t.Run("DocumentExport", func(t *testing.T) {
				f.InternalTestDocumentExport(t)
				t.Run("DocumentLink", func(t *testing.T) {
					f.InternalTestDocumentLink(t)
				})
			})
		})
	})
	t.Run("Shortcuts", f.InternalTestShortcuts)
	t.Run("UnTrash", f.InternalTestUnTrash)
	t.Run("CopyOrMoveID", f.InternalTestCopyOrMoveID)
	t.Run("Query", f.InternalTestQuery)
	t.Run("AgeQuery", f.InternalTestAgeQuery)
	t.Run("SingleQuoteFolder", f.InternalTestSingleQuoteFolder)
	t.Run("MoveDuplicateParent", f.InternalTestMoveDuplicateParent)
	t.Run("ShouldRetry", f.InternalTestShouldRetry)
}

var _ fstests.InternalTester = (*Fs)(nil)

func TestRefillListRInputStopsWhenInputClosed(t *testing.T) {
	mu := stdsync.Mutex{}
	wg := stdsync.WaitGroup{}
	in := make(chan listREntry, listRInputBuffer)
	overflow := []listREntry{{id: "folder", path: "folder"}}

	mu.Lock()
	close(in)
	in = nil
	mu.Unlock()

	done := make(chan bool, 1)
	go func() {
		done <- refillListRInput(&mu, &in, &overflow, &wg)
	}()
	select {
	case ok := <-done:
		require.False(t, ok, "refill continued after the input channel was closed")
	case <-time.After(time.Second):
		t.Fatal("refill blocked after the input channel was closed")
	}
	require.Len(t, overflow, 1)

	finished := make(chan struct{})
	go func() {
		wg.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("refill incremented the wait group after the input channel was closed")
	}
}

func TestRefillListRInputSendsQueuedDirectory(t *testing.T) {
	mu := stdsync.Mutex{}
	wg := stdsync.WaitGroup{}
	in := make(chan listREntry, listRInputBuffer)
	overflow := []listREntry{{id: "folder", path: "folder"}}

	require.True(t, refillListRInput(&mu, &in, &overflow, &wg), "refill stopped while the input channel was open")
	require.Empty(t, overflow)
	got := <-in
	require.Equal(t, listREntry{id: "folder", path: "folder"}, got)
	wg.Done()
}

const unstructured429HTML = "<!DOCTYPE html><html><body>" +
	"<h1>429 Too Many Requests</h1>" +
	"<p>Sorry, automated queries are not allowed.</p></body></html>"

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, time.December, 30, 12, 0, 0, 0, time.UTC)
	header := func(value string) http.Header {
		return http.Header{"Retry-After": {value}}
	}
	for _, test := range []struct {
		name       string
		header     http.Header
		want       time.Duration
		wantStatus retryAfterStatus
	}{
		{"nil header", nil, 0, retryAfterNone},
		{"empty header", http.Header{}, 0, retryAfterNone},
		{"empty value", header(""), 0, retryAfterNone},
		{"whitespace value", header(" \t "), 0, retryAfterNone},
		{"positive seconds", header("5"), 5 * time.Second, retryAfterValid},
		{"seconds with leading zeros", header("00005"), 5 * time.Second, retryAfterValid},
		{"seconds with surrounding whitespace", header(" 12 "), 12 * time.Second, retryAfterValid},
		{"seconds at maximum cap", header("300"), maxUnstructured429RetryAfter, retryAfterValid},
		{"seconds over maximum cap", header("301"), 301 * time.Second, retryAfterTooLong},
		{"one hour seconds", header("3600"), time.Hour, retryAfterTooLong},
		{"zero seconds", header("0"), 0, retryAfterNone},
		{"all-zero seconds", header("000"), 0, retryAfterNone},
		{"negative seconds", header("-3"), 0, retryAfterNone},
		{"leading plus sign", header("+5"), 0, retryAfterNone},
		{"seconds duration overflow", header("99999999999"), 0, retryAfterTooLong},
		{"seconds int64 overflow", header("99999999999999999999999"), 0, retryAfterTooLong},
		{"future HTTP-date", header(now.Add(90 * time.Second).Format(http.TimeFormat)), 90 * time.Second, retryAfterValid},
		{"HTTP-date at maximum cap", header(now.Add(maxUnstructured429RetryAfter).Format(http.TimeFormat)), maxUnstructured429RetryAfter, retryAfterValid},
		{"HTTP-date over maximum cap", header(now.Add(maxUnstructured429RetryAfter + time.Second).Format(http.TimeFormat)), maxUnstructured429RetryAfter + time.Second, retryAfterTooLong},
		{"far future HTTP-date", header(time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC).Format(http.TimeFormat)), time.Date(2099, time.January, 1, 0, 0, 0, 0, time.UTC).Sub(now), retryAfterTooLong},
		{"past HTTP-date", header(now.Add(-time.Minute).Format(http.TimeFormat)), 0, retryAfterNone},
		{"HTTP-date equal to now", header(now.Format(http.TimeFormat)), 0, retryAfterNone},
		{"invalid value", header("soon"), 0, retryAfterNone},
		{"fractional seconds", header("1.5"), 0, retryAfterNone},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, status := parseRetryAfter(test.header, now)
			assert.Equal(t, test.want, got)
			assert.Equal(t, test.wantStatus, status)
		})
	}
}

func TestUnstructured429Backoff(t *testing.T) {
	zeroJitter := func(int64) int64 { return 0 }
	maxJitter := func(n int64) int64 { return n - 1 }

	wantBases := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		16 * time.Second,
		16 * time.Second,
	}
	for i, wantBase := range wantBases {
		attempt := i + 1
		assert.Equal(t, wantBase, unstructured429Backoff(attempt, 0, zeroJitter), "attempt %d zero jitter", attempt)
		assert.Equal(t, wantBase+time.Second-1, unstructured429Backoff(attempt, 0, maxJitter), "attempt %d max jitter", attempt)
	}

	seen := make(map[time.Duration]struct{})
	for range 32 {
		d := unstructured429Backoff(1, time.Second, rand.Int63n)
		assert.GreaterOrEqual(t, d, time.Second)
		assert.Less(t, d, 2*time.Second)
		seen[d] = struct{}{}
	}
	assert.Greater(t, len(seen), 1, "expected randomized jitter across samples")
}

func TestDriveCalculatorUnstructured429(t *testing.T) {
	calc := &driveCalculator{GoogleDrive: pacer.NewGoogleDrive(pacer.MinSleep(time.Millisecond))}

	u429Err := fserrors.RetryError(&unstructured429RetryError{
		error:      &googleapi.Error{Code: http.StatusTooManyRequests, Body: unstructured429HTML},
		retryAfter: 5 * time.Second,
	})
	assert.Equal(t, time.Duration(0), calc.Calculate(pacer.State{ConsecutiveRetries: 1, LastError: u429Err}))
	assert.Equal(t, time.Duration(0), calc.Calculate(pacer.State{ConsecutiveRetries: 3, LastError: u429Err}))

	err503 := fserrors.RetryError(&googleapi.Error{Code: http.StatusServiceUnavailable})
	delay503 := calc.Calculate(pacer.State{ConsecutiveRetries: 1, LastError: err503})
	assert.GreaterOrEqual(t, delay503, time.Second)
	assert.Less(t, delay503, 2*time.Second)
}

func TestShouldRetryUnstructured429(t *testing.T) {
	ctx := context.Background()
	err429 := &googleapi.Error{Code: http.StatusTooManyRequests, Body: unstructured429HTML}
	require.False(t, fserrors.ShouldRetry(err429), "a bare 429 must reach the drive-specific retry logic")

	for _, stopOnUploadLimit := range []bool{false, true} {
		t.Run(fmt.Sprintf("stopOnUploadLimit=%v", stopOnUploadLimit), func(t *testing.T) {
			f := &Fs{}
			f.opt.StopOnUploadLimit = stopOnUploadLimit
			retry, gotErr := f.shouldRetry(ctx, err429)
			assert.True(t, retry)
			assert.ErrorIs(t, gotErr, err429)
			var u429 *unstructured429RetryError
			require.ErrorAs(t, gotErr, &u429)
			assert.Equal(t, time.Duration(0), u429.retryAfter)
			_, isRetryAfter := pacer.IsRetryAfter(gotErr)
			assert.False(t, isRetryAfter)
		})
	}

	t.Run("403 with the same HTML is not retried", func(t *testing.T) {
		err403 := &googleapi.Error{Code: http.StatusForbidden, Body: unstructured429HTML}
		f := &Fs{}
		retry, gotErr := f.shouldRetry(ctx, err403)
		assert.False(t, retry)
		assert.Equal(t, err403, gotErr)
	})
}

func TestShouldRetryUnstructured429RetryAfter(t *testing.T) {
	ctx := context.Background()

	t.Run("delay-seconds", func(t *testing.T) {
		err := &googleapi.Error{
			Code:   http.StatusTooManyRequests,
			Body:   unstructured429HTML,
			Header: http.Header{"Retry-After": {"7"}},
		}
		f := &Fs{}
		retry, gotErr := f.shouldRetry(ctx, err)
		require.True(t, retry)
		assert.ErrorIs(t, gotErr, err)
		var u429 *unstructured429RetryError
		require.ErrorAs(t, gotErr, &u429)
		assert.Equal(t, 7*time.Second, u429.retryAfter)
		_, isPacerRetryAfter := pacer.IsRetryAfter(gotErr)
		assert.False(t, isPacerRetryAfter)
	})

	t.Run("HTTP-date", func(t *testing.T) {
		retryAt := time.Now().Add(10 * time.Second).UTC().Truncate(time.Second)
		err := &googleapi.Error{
			Code:   http.StatusTooManyRequests,
			Body:   unstructured429HTML,
			Header: http.Header{"Retry-After": {retryAt.Format(http.TimeFormat)}},
		}
		f := &Fs{}
		before := time.Now()
		retry, gotErr := f.shouldRetry(ctx, err)
		after := time.Now()
		require.True(t, retry)
		assert.ErrorIs(t, gotErr, err)
		var u429 *unstructured429RetryError
		require.ErrorAs(t, gotErr, &u429)
		assert.Greater(t, u429.retryAfter, time.Duration(0))
		assert.GreaterOrEqual(t, u429.retryAfter, retryAt.Sub(after))
		assert.LessOrEqual(t, u429.retryAfter, retryAt.Sub(before))
	})
}

func TestShouldRetryUnstructured429InvalidRetryAfter(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	for _, test := range []struct {
		name   string
		header string
	}{
		{"zero seconds", "0"},
		{"negative seconds", "-3"},
		{"leading plus sign", "+5"},
		{"past HTTP-date", now.Add(-time.Minute).UTC().Format(http.TimeFormat)},
		{"malformed", "not-a-delay"},
		{"whitespace only", "   "},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := &googleapi.Error{
				Code:   http.StatusTooManyRequests,
				Body:   unstructured429HTML,
				Header: http.Header{"Retry-After": {test.header}},
			}
			f := &Fs{}
			retry, gotErr := f.shouldRetry(ctx, err)
			assert.True(t, retry)
			assert.ErrorIs(t, gotErr, err)
			var u429 *unstructured429RetryError
			require.ErrorAs(t, gotErr, &u429)
			assert.Equal(t, time.Duration(0), u429.retryAfter)
			_, isRetryAfter := pacer.IsRetryAfter(gotErr)
			assert.False(t, isRetryAfter)
		})
	}
}

func TestShouldRetryUnstructured429ExcessiveRetryAfter(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	for _, test := range []struct {
		name   string
		header string
	}{
		{"one hour seconds", "3600"},
		{"seconds over cap", "301"},
		{"duration overflow seconds", "99999999999"},
		{"int64 overflow seconds", "99999999999999999999999"},
		{"far future HTTP-date", now.Add(24 * time.Hour).UTC().Format(http.TimeFormat)},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := &googleapi.Error{
				Code:   http.StatusTooManyRequests,
				Body:   unstructured429HTML,
				Header: http.Header{"Retry-After": {test.header}},
			}
			f := &Fs{}
			retry, gotErr := f.shouldRetry(ctx, err)
			assert.False(t, retry)
			assert.ErrorIs(t, gotErr, err)
			assert.True(t, fserrors.IsNoRetryError(gotErr))
			assert.False(t, fserrors.IsFatalError(gotErr))
			assert.False(t, fserrors.IsRetryAfterError(gotErr))
			_, isPacerRetryAfter := pacer.IsRetryAfter(gotErr)
			assert.False(t, isPacerRetryAfter)
			var gerr *googleapi.Error
			require.ErrorAs(t, gotErr, &gerr)
			assert.Equal(t, http.StatusTooManyRequests, gerr.Code)
		})
	}
}

func TestShouldRetryContextCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f := &Fs{}

	t.Run("nil error", func(t *testing.T) {
		retry, err := f.shouldRetry(ctx, nil)
		assert.False(t, retry)
		assert.ErrorIs(t, err, context.Canceled)
	})

	t.Run("unstructured 429", func(t *testing.T) {
		err429 := &googleapi.Error{Code: http.StatusTooManyRequests, Body: unstructured429HTML}
		retry, err := f.shouldRetry(ctx, err429)
		assert.False(t, retry)
		// fserrors.ContextError only substitutes ctx.Err() when err is nil.
		assert.Equal(t, err429, err)
		_, isRetryAfter := pacer.IsRetryAfter(err)
		assert.False(t, isRetryAfter)
	})
}

func TestShouldRetryStructuredErrors(t *testing.T) {
	ctx := context.Background()
	structured429 := func(reason, message string) *googleapi.Error {
		return &googleapi.Error{
			Code:   http.StatusTooManyRequests,
			Errors: []googleapi.ErrorItem{{Reason: reason, Message: message}},
			Header: http.Header{"Retry-After": {"30"}},
		}
	}
	check := func(t *testing.T, f *Fs, err error, wantRetry, wantFatal bool) {
		t.Helper()
		retry, gotErr := f.shouldRetry(ctx, err)
		assert.Equal(t, wantRetry, retry)
		if wantFatal {
			assert.True(t, fserrors.IsFatalError(gotErr))
			assert.ErrorIs(t, gotErr, err)
		} else {
			assert.Equal(t, err, gotErr)
		}
	}

	t.Run("429 quotaExceeded with upload limit stops", func(t *testing.T) {
		f := &Fs{}
		f.opt.StopOnUploadLimit = true
		check(t, f, structured429("quotaExceeded", ""), false, true)
	})
	t.Run("429 dailyLimitExceeded is not retried", func(t *testing.T) {
		f := &Fs{}
		f.opt.StopOnUploadLimit = true
		check(t, f, structured429("dailyLimitExceeded", ""), false, false)
	})
	t.Run("429 userRateLimitExceeded with upload limit stops", func(t *testing.T) {
		f := &Fs{}
		f.opt.StopOnUploadLimit = true
		check(t, f, structured429("userRateLimitExceeded", "User rate limit exceeded."), false, true)
	})
	t.Run("429 downloadQuotaExceeded with download limit stops", func(t *testing.T) {
		f := &Fs{}
		f.opt.StopOnDownloadLimit = true
		check(t, f, structured429("downloadQuotaExceeded", ""), false, true)
	})
	t.Run("429 teamDriveFileLimitExceeded with upload limit stops", func(t *testing.T) {
		f := &Fs{}
		f.opt.StopOnUploadLimit = true
		check(t, f, structured429("teamDriveFileLimitExceeded", ""), false, true)
	})
	t.Run("429 storageQuotaExceeded with upload limit stops", func(t *testing.T) {
		f := &Fs{}
		f.opt.StopOnUploadLimit = true
		check(t, f, structured429("storageQuotaExceeded", ""), false, true)
	})
	t.Run("429 structured rate limit still retries", func(t *testing.T) {
		f := &Fs{}
		check(t, f, structured429("rateLimitExceeded", ""), true, false)
	})
	t.Run("404 not found", func(t *testing.T) {
		err := &googleapi.Error{Code: http.StatusNotFound, Header: http.Header{"Retry-After": {"30"}}}
		f := &Fs{}
		check(t, f, err, false, false)
	})
	t.Run("410 gone", func(t *testing.T) {
		err := &googleapi.Error{Code: http.StatusGone, Header: http.Header{"Retry-After": {"30"}}}
		f := &Fs{}
		check(t, f, err, false, false)
	})
}

func TestResumableUploadUnstructured429Retry(t *testing.T) {
	content := []byte("abcdefghijkl")
	const chunkSize = 4

	type chunkRequest struct {
		contentRange string
		body         []byte
		at           time.Time
	}
	var (
		mu         stdsync.Mutex
		requests   []chunkRequest
		assembled  = make([]byte, len(content))
		handlerErr error
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			mu.Lock()
			handlerErr = err
			mu.Unlock()
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		contentRange := r.Header.Get("Content-Range")
		requests = append(requests, chunkRequest{contentRange: contentRange, body: body, at: now})
		if len(requests) == 2 {
			w.Header().Set("Content-Type", "text/html")
			w.Header().Set("Retry-After", "1")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(unstructured429HTML))
			return
		}
		var start, end, total int64
		if n, err := fmt.Sscanf(contentRange, "bytes %d-%d/%d", &start, &end, &total); err != nil || n != 3 {
			handlerErr = fmt.Errorf("unexpected Content-Range %q", contentRange)
			http.Error(w, handlerErr.Error(), http.StatusBadRequest)
			return
		}
		if total != int64(len(content)) || start < 0 || end < start || end >= total || int64(len(body)) != end-start+1 {
			handlerErr = fmt.Errorf("invalid chunk %q with %d bytes", contentRange, len(body))
			http.Error(w, handlerErr.Error(), http.StatusBadRequest)
			return
		}
		copy(assembled[start:end+1], body)
		if end+1 == total {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"id":"fake-id","name":"remote"}`))
			return
		}
		w.WriteHeader(statusResumeIncomplete)
	}))
	defer server.Close()

	f := newUploadRetryTestFs(server.Client(), chunkSize, 0)
	rx := &resumableUpload{
		f:             f,
		remote:        "remote",
		URI:           server.URL,
		Media:         bytes.NewReader(content),
		MediaType:     "application/octet-stream",
		ContentLength: int64(len(content)),
	}
	info, err := rx.Upload(context.Background())
	require.NoError(t, err)
	require.NotNil(t, info)
	assert.Equal(t, "fake-id", info.Id)

	mu.Lock()
	defer mu.Unlock()
	require.NoError(t, handlerErr)
	require.Len(t, requests, 4)
	wantRanges := []string{"bytes 0-3/12", "bytes 4-7/12", "bytes 4-7/12", "bytes 8-11/12"}
	for i, want := range wantRanges {
		assert.Equal(t, want, requests[i].contentRange, "request %d", i)
	}
	assert.Equal(t, content[:4], requests[0].body)
	assert.Equal(t, content[4:8], requests[1].body)
	assert.Equal(t, content[4:8], requests[2].body)
	assert.Equal(t, content[8:12], requests[3].body)
	assert.Equal(t, content, assembled)
	// First retry from an idle pacer must actually wait the full Retry-After duration.
	retryGap := requests[2].at.Sub(requests[1].at)
	assert.GreaterOrEqual(t, retryGap, time.Second, "first retry must obey Retry-After: 1")
	assert.Less(t, retryGap, 2500*time.Millisecond, "first retry should not double-sleep")
	assert.Less(t, requests[3].at.Sub(requests[2].at), 500*time.Millisecond, "subsequent chunk should not be delayed")
}

func TestResumableUploadUnstructured429FirstRetryBackoff(t *testing.T) {
	const content = "01234567"
	var (
		mu    stdsync.Mutex
		times []time.Time
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		times = append(times, time.Now())
		n := len(times)
		mu.Unlock()
		if n == 1 {
			w.Header().Set("Content-Type", "text/html")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(unstructured429HTML))
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"fake-id","name":"remote"}`))
	}))
	defer server.Close()

	f := newUploadRetryTestFs(server.Client(), len(content), 3)
	rx := &resumableUpload{
		f:             f,
		remote:        "remote",
		URI:           server.URL,
		Media:         strings.NewReader(content),
		MediaType:     "application/octet-stream",
		ContentLength: int64(len(content)),
	}
	info, err := rx.Upload(context.Background())
	require.NoError(t, err)
	require.NotNil(t, info)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, times, 2)
	gap := times[1].Sub(times[0])
	assert.GreaterOrEqual(t, gap, time.Second, "first retry without Retry-After must actually wait exponential backoff")
	assert.Less(t, gap, 2500*time.Millisecond, "first retry must not add a second pacer wait")
}

func TestPacerCallUnstructured429NoDoubleWait(t *testing.T) {
	// Use a short base backoff for bare 429 while pacer.GoogleDrive still uses
	// its standard >=1s backoff; any double-wait from pacer would push the
	// second retry interval past 1s and fail this test.
	f := newUploadRetryTestFs(nil, 8, 4)
	f.unstructured429BaseBackoff = 80 * time.Millisecond

	var times []time.Time
	err := f.pacerCall(context.Background(), func() (bool, error) {
		times = append(times, time.Now())
		if len(times) <= 2 {
			return f.shouldRetry(context.Background(), &googleapi.Error{
				Code: http.StatusTooManyRequests,
				Body: unstructured429HTML,
			})
		}
		return false, nil
	})
	require.NoError(t, err)
	require.Len(t, times, 3)

	gap1 := times[1].Sub(times[0])
	gap2 := times[2].Sub(times[1])
	assert.GreaterOrEqual(t, gap1, 80*time.Millisecond)
	assert.Less(t, gap1, 600*time.Millisecond)
	assert.GreaterOrEqual(t, gap2, 160*time.Millisecond)
	assert.Less(t, gap2, 700*time.Millisecond, "second retry must not stack pacer.GoogleDrive backoff")
}

func TestPacerCallUnstructured429ContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var attempts atomic.Int32
	f := newUploadRetryTestFs(nil, 8, 3)
	started := time.Now()
	err := f.pacerCall(ctx, func() (bool, error) {
		attempts.Add(1)
		go func() {
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()
		return f.shouldRetry(ctx, &googleapi.Error{
			Code:   http.StatusTooManyRequests,
			Body:   unstructured429HTML,
			Header: http.Header{"Retry-After": {"30"}},
		})
	})
	elapsed := time.Since(started)
	assert.ErrorIs(t, err, context.Canceled)
	assert.Equal(t, int32(1), attempts.Load(), "canceled wait must not issue another request")
	assert.Less(t, elapsed, 500*time.Millisecond, "cancel must abort the Retry-After sleep promptly")

	// The shared Fs pacer must remain immediately usable after a canceled 429 wait.
	followUpStart := time.Now()
	err = f.pacerCall(context.Background(), func() (bool, error) {
		return false, nil
	})
	require.NoError(t, err)
	assert.Less(t, time.Since(followUpStart), 200*time.Millisecond)
}

func TestResumableUploadUnstructured429RetryLimit(t *testing.T) {
	content := []byte("abcdefghijklmnop")
	const chunkSize = 8
	const maxAttempts = 2

	var (
		mu    stdsync.Mutex
		times []time.Time
	)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		times = append(times, time.Now())
		n := len(times)
		mu.Unlock()
		w.Header().Set("Content-Type", "text/html")
		if n == maxAttempts {
			// Final failed attempt asks for 30s; exhausted retries must not sleep.
			w.Header().Set("Retry-After", "30")
		}
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(unstructured429HTML))
	}))
	defer server.Close()

	f := newUploadRetryTestFs(server.Client(), chunkSize, maxAttempts)
	f.unstructured429BaseBackoff = 60 * time.Millisecond
	rx := &resumableUpload{
		f:             f,
		remote:        "remote",
		URI:           server.URL,
		Media:         bytes.NewReader(content),
		MediaType:     "application/octet-stream",
		ContentLength: int64(len(content)),
	}
	info, err := rx.Upload(context.Background())
	finishedAt := time.Now()
	require.Error(t, err)
	assert.Nil(t, info)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, times, maxAttempts, "pacer retries is the total number of attempts")
	assert.GreaterOrEqual(t, times[1].Sub(times[0]), 60*time.Millisecond, "first retry must wait before sending")
	assert.Less(t, finishedAt.Sub(times[1]), 500*time.Millisecond, "exhausted retries must not sleep for trailing Retry-After")

	var gerr *googleapi.Error
	require.ErrorAs(t, err, &gerr)
	assert.Equal(t, http.StatusTooManyRequests, gerr.Code)
	assert.True(t, fserrors.IsRetryError(err))
}

func TestResumableUploadUnstructured429ExcessiveRetryAfter(t *testing.T) {
	now := time.Now()
	for _, test := range []struct {
		name   string
		header string
	}{
		{"one hour", "3600"},
		{"duration overflow", "99999999999"},
		{"far future HTTP-date", now.Add(24 * time.Hour).UTC().Format(http.TimeFormat)},
	} {
		t.Run(test.name, func(t *testing.T) {
			var attempts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				attempts.Add(1)
				w.Header().Set("Content-Type", "text/html")
				w.Header().Set("Retry-After", test.header)
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(unstructured429HTML))
			}))
			defer server.Close()

			const content = "01234567"
			f := newUploadRetryTestFs(server.Client(), len(content), 5)
			rx := &resumableUpload{
				f:             f,
				remote:        "remote",
				URI:           server.URL,
				Media:         strings.NewReader(content),
				MediaType:     "application/octet-stream",
				ContentLength: int64(len(content)),
			}
			started := time.Now()
			info, err := rx.Upload(context.Background())
			assert.Less(t, time.Since(started), 500*time.Millisecond)
			require.Error(t, err)
			assert.Nil(t, info)
			assert.Equal(t, int32(1), attempts.Load(), "must fail immediately instead of retrying early")
			assert.True(t, fserrors.IsNoRetryError(err))
			assert.False(t, fserrors.IsRetryError(err))
			assert.False(t, fserrors.IsFatalError(err))
			var gerr *googleapi.Error
			require.ErrorAs(t, err, &gerr)
			assert.Equal(t, http.StatusTooManyRequests, gerr.Code)

			// Ensure the shared pacer is unaffected for subsequent requests.
			followUpStart := time.Now()
			require.NoError(t, f.pacerCall(context.Background(), func() (bool, error) {
				return false, nil
			}))
			assert.Less(t, time.Since(followUpStart), 200*time.Millisecond)
		})
	}
}

func TestResumableUploadInvalidSessionStopsRetrying(t *testing.T) {
	for _, test := range []struct {
		name         string
		codes        []int
		wantAttempts int
		wantCode     int
	}{
		{"404", []int{http.StatusNotFound}, 1, http.StatusNotFound},
		{"410", []int{http.StatusGone}, 1, http.StatusGone},
		{"429 then 404", []int{http.StatusTooManyRequests, http.StatusNotFound}, 2, http.StatusNotFound},
		{"429 then 410", []int{http.StatusTooManyRequests, http.StatusGone}, 2, http.StatusGone},
	} {
		t.Run(test.name, func(t *testing.T) {
			var (
				mu    stdsync.Mutex
				times []time.Time
			)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				mu.Lock()
				times = append(times, time.Now())
				n := len(times)
				mu.Unlock()
				code := test.codes[min(n-1, len(test.codes)-1)]
				w.Header().Set("Content-Type", "text/html")
				w.WriteHeader(code)
				_, _ = fmt.Fprintf(w, "<html><body>upload error %d</body></html>", code)
			}))
			defer server.Close()

			const content = "01234567"
			f := newUploadRetryTestFs(server.Client(), len(content), 5)
			f.unstructured429BaseBackoff = 20 * time.Millisecond
			rx := &resumableUpload{
				f:             f,
				remote:        "remote",
				URI:           server.URL,
				Media:         strings.NewReader(content),
				MediaType:     "application/octet-stream",
				ContentLength: int64(len(content)),
			}
			info, err := rx.Upload(context.Background())
			require.Error(t, err)
			assert.Nil(t, info)

			mu.Lock()
			defer mu.Unlock()
			require.Len(t, times, test.wantAttempts)
			if test.wantAttempts == 2 {
				assert.GreaterOrEqual(t, times[1].Sub(times[0]), 20*time.Millisecond)
			}

			var gerr *googleapi.Error
			require.ErrorAs(t, err, &gerr)
			assert.Equal(t, test.wantCode, gerr.Code)
		})
	}
}

func newUploadRetryTestFs(client *http.Client, chunkSize, retries int) *Fs {
	f := &Fs{
		pacer:  newDrivePacer(context.Background(), time.Millisecond, defaultBurst),
		client: client,
	}
	f.opt.ChunkSize = fs.SizeSuffix(chunkSize)
	if retries > 0 {
		f.pacer.SetRetries(retries)
	}
	return f
}
