package s3check

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// The example "GET Object" of the Amazon S3 documentation of Signature Version 4 (header-based authentication).
func TestSignMatchesTheDocumentedExample(t *testing.T) {
	req, _ := http.NewRequest(http.MethodGet, "https://examplebucket.s3.amazonaws.com/test.txt", nil)
	req.Header.Set("Range", "bytes=0-9")
	Sign(req, "AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "us-east-1", time.Date(2013, 5, 24, 0, 0, 0, 0, time.UTC))
	want := "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, " +
		"SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"
	if got := req.Header.Get("Authorization"); got != want {
		t.Fatalf("Authorization\n got %s\nwant %s", got, want)
	}
}

func TestObjectPath(t *testing.T) {
	for _, c := range []struct{ folder, want string }{{"", "/b/snap"}, {"c1", "/b/c1/snap"}, {"/a/b/", "/b/a/b/snap"}} {
		if got := ObjectPath(Target{Bucket: "b", Folder: c.folder}, "snap"); got != c.want {
			t.Errorf("folder %q: %s, want %s", c.folder, got, c.want)
		}
	}
}

func TestHead(t *testing.T) {
	var seen *http.Request
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r
		if strings.HasSuffix(r.URL.Path, "/there") {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	target := Target{Endpoint: strings.TrimPrefix(srv.URL, "https://"), Bucket: "snapshots", Folder: "c1", AccessKey: "k", SecretKey: "s", SkipVerify: true}
	code, err := Head(context.Background(), target, "there")
	if err != nil || code != 200 {
		t.Fatalf("there: %d %v", code, err)
	}
	if seen.Method != http.MethodHead || seen.URL.Path != "/snapshots/c1/there" || !strings.HasPrefix(seen.Header.Get("Authorization"), "AWS4-HMAC-SHA256 Credential=k/") {
		t.Fatalf("request: %s %s %q", seen.Method, seen.URL.Path, seen.Header.Get("Authorization"))
	}
	if code, err = Head(context.Background(), target, "missing"); err != nil || code != 404 {
		t.Fatalf("missing: %d %v", code, err)
	}
	// Without the skip the test server's certificate is not trusted: no answer, an error.
	target.SkipVerify = false
	if _, err = Head(context.Background(), target, "there"); err == nil {
		t.Fatal("an untrusted certificate must be an error")
	}
	srv.Close()
	target.SkipVerify = true
	if _, err = Head(context.Background(), target, "there"); err == nil {
		t.Fatal("a store that is down must be an error")
	}
}
