// Package s3check asks an S3 store whether an object exists, with a signed HEAD request (AWS Signature Version 4,
// standard library only). It is used before a control plane is rebuilt from a snapshot: a wrong snapshot name or a
// store that does not answer is found before anything is created.
package s3check

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

// Target is an S3 bucket as RKE2 is configured with it (etcd-s3-*).
type Target struct {
	Endpoint   string // host[:port], as in etcd-s3-endpoint; empty means s3.amazonaws.com
	Region     string // empty means us-east-1
	Bucket     string
	Folder     string
	AccessKey  string
	SecretKey  string
	CA         []byte // PEM; empty means the system's authorities
	SkipVerify bool
	Insecure   bool // plain HTTP
}

// emptyHash is the SHA-256 of an empty body.
const emptyHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

func hmacSHA256(key []byte, data string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(data))
	return h.Sum(nil)
}

func hashHex(data string) string {
	sum := sha256.Sum256([]byte(data))
	return hex.EncodeToString(sum[:])
}

// uriEncode encodes a path as Signature Version 4 wants it: every byte but the unreserved ones, "/" kept.
func uriEncode(path string) string {
	var b strings.Builder
	for i := 0; i < len(path); i++ {
		c := path[i]
		switch {
		case c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c >= '0' && c <= '9', c == '-', c == '_', c == '.', c == '~', c == '/':
			b.WriteByte(c)
		default:
			fmt.Fprintf(&b, "%%%02X", c)
		}
	}
	return b.String()
}

// Sign adds the Signature Version 4 headers to a request without a body. Every header already set is signed.
func Sign(req *http.Request, accessKey, secretKey, region string, now time.Time) {
	if region == "" {
		region = "us-east-1"
	}
	stamp := now.UTC().Format("20060102T150405Z")
	day := stamp[:8]
	req.Header.Set("X-Amz-Date", stamp)
	req.Header.Set("X-Amz-Content-Sha256", emptyHash)
	headers := map[string]string{"host": req.URL.Host}
	names := []string{"host"}
	for k, v := range req.Header {
		n := strings.ToLower(k)
		headers[n] = strings.TrimSpace(strings.Join(v, ","))
		names = append(names, n)
	}
	sort.Strings(names)
	var canonical strings.Builder
	for _, n := range names {
		canonical.WriteString(n + ":" + headers[n] + "\n")
	}
	signed := strings.Join(names, ";")
	request := strings.Join([]string{req.Method, uriEncode(req.URL.Path), req.URL.RawQuery, canonical.String(), signed, emptyHash}, "\n")
	scope := day + "/" + region + "/s3/aws4_request"
	toSign := strings.Join([]string{"AWS4-HMAC-SHA256", stamp, scope, hashHex(request)}, "\n")
	key := hmacSHA256(hmacSHA256(hmacSHA256(hmacSHA256([]byte("AWS4"+secretKey), day), region), "s3"), "aws4_request")
	req.Header.Set("Authorization", fmt.Sprintf("AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		accessKey, scope, signed, hex.EncodeToString(hmacSHA256(key, toSign))))
}

// ObjectPath is the path of an object of the target, path style.
func ObjectPath(t Target, object string) string {
	p := "/" + t.Bucket + "/"
	if f := strings.Trim(t.Folder, "/"); f != "" {
		p += f + "/"
	}
	return p + object
}

// Head asks for the object and returns the HTTP status. An error means that the store gave no answer.
func Head(ctx context.Context, t Target, object string) (int, error) {
	if t.Bucket == "" {
		return 0, errors.New("no bucket")
	}
	host := t.Endpoint
	if host == "" {
		host = "s3.amazonaws.com"
	}
	scheme := "https"
	if t.Insecure {
		scheme = "http"
	}
	tlsConfig := &tls.Config{MinVersion: tls.VersionTLS12, InsecureSkipVerify: t.SkipVerify} //nolint:gosec // as etcd-s3-skip-ssl-verify says
	if len(t.CA) > 0 {
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(t.CA) {
			return 0, errors.New("the endpoint CA is not a PEM certificate")
		}
		tlsConfig.RootCAs = pool
	}
	u := url.URL{Scheme: scheme, Host: host, Path: ObjectPath(t, object)}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, u.String(), nil)
	if err != nil {
		return 0, err
	}
	Sign(req, t.AccessKey, t.SecretKey, t.Region, time.Now())
	client := &http.Client{Timeout: 20 * time.Second, Transport: &http.Transport{TLSClientConfig: tlsConfig, DisableKeepAlives: true}}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	_ = resp.Body.Close()
	return resp.StatusCode, nil
}
