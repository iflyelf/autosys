package server

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/semaphoreui/semaphore/db"
)

// AwsSmStorageTokenDeserializer 解密密钥库自身的 AWS Secret Access Key。
type AwsSmStorageTokenDeserializer interface {
	DeserializeSecret(key *db.AccessKey) error
}

// AwsSmAccessKeyDeserializer 把 access key 的明文存放到 AWS Secrets Manager。
type AwsSmAccessKeyDeserializer struct {
	externalStorageDeserializer
}

func NewAwsSmAccessKeyDeserializer(
	accessKeyRepo db.AccessKeyManager,
	secretStorageRepo db.SecretStorageRepository,
	tokenDeserializer AwsSmStorageTokenDeserializer,
) *AwsSmAccessKeyDeserializer {
	return &AwsSmAccessKeyDeserializer{externalStorageDeserializer{
		accessKeyRepo:     accessKeyRepo,
		secretStorageRepo: secretStorageRepo,
		decryptor:         tokenDeserializer,
	}}
}

func (d *AwsSmAccessKeyDeserializer) DeleteSecret(key *db.AccessKey) error {
	return d.deleteSecret(key)
}

func (d *AwsSmAccessKeyDeserializer) SerializeSecret(key *db.AccessKey) error {
	return d.serialize(key)
}

func (d *AwsSmAccessKeyDeserializer) DeserializeSecret(key *db.AccessKey) (string, error) {
	return d.deserialize(key)
}

// ---------- AWS Secrets Manager 后端 ----------

type awsSmBackend struct {
	endpoint        string
	region          string
	accessKeyID     string
	secretAccessKey string
	sessionToken    string
	client          *http.Client
}

type awsAPIError struct {
	status  int
	kind    string
	message string
}

func (e *awsAPIError) Error() string {
	if e.message != "" {
		return fmt.Sprintf("aws secrets manager %s: %s", e.kind, e.message)
	}
	return fmt.Sprintf("aws secrets manager %s (status %d)", e.kind, e.status)
}

func newAwsSmBackend(storage db.SecretStorage, secretKey string) (*awsSmBackend, error) {
	region := storageParamString(storage, "region")
	if region == "" {
		return nil, errors.New("aws region is required")
	}
	endpoint := strings.TrimRight(storageParamString(storage, "endpoint_url"), "/")
	if endpoint == "" {
		endpoint = "https://secretsmanager." + region + ".amazonaws.com"
	}
	b := &awsSmBackend{
		endpoint: endpoint,
		region:   region,
		client:   &http.Client{Timeout: 30 * time.Second},
	}
	if storageParamBool(storage, "use_iam_role") {
		if err := b.loadAmbientCredentials(); err != nil {
			return nil, err
		}
		return b, nil
	}
	b.accessKeyID = storageParamString(storage, "access_key_id")
	b.secretAccessKey = secretKey
	if b.accessKeyID == "" || b.secretAccessKey == "" {
		return nil, errors.New("aws access key id and secret access key are required")
	}
	return b, nil
}

// loadAmbientCredentials 使用环境变量或 EC2 实例角色 (IMDSv2) 获取临时凭据。
func (b *awsSmBackend) loadAmbientCredentials() error {
	if id, secret := os.Getenv("AWS_ACCESS_KEY_ID"), os.Getenv("AWS_SECRET_ACCESS_KEY"); id != "" && secret != "" {
		b.accessKeyID, b.secretAccessKey, b.sessionToken = id, secret, os.Getenv("AWS_SESSION_TOKEN")
		return nil
	}
	client := &http.Client{Timeout: 2 * time.Second}
	tokenReq, err := http.NewRequest(http.MethodPut, "http://169.254.169.254/latest/api/token", nil)
	if err != nil {
		return err
	}
	tokenReq.Header.Set("X-aws-ec2-metadata-token-ttl-seconds", "21600")
	token := ""
	if resp, err := client.Do(tokenReq); err == nil {
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			token = strings.TrimSpace(string(data))
		}
	}
	get := func(metaPath string) (string, error) {
		req, err := http.NewRequest(http.MethodGet, "http://169.254.169.254"+metaPath, nil)
		if err != nil {
			return "", err
		}
		if token != "" {
			req.Header.Set("X-aws-ec2-metadata-token", token)
		}
		resp, err := client.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close() //nolint:errcheck
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		if resp.StatusCode != http.StatusOK {
			return "", fmt.Errorf("metadata service returned status %d", resp.StatusCode)
		}
		return string(data), nil
	}
	roles, err := get("/latest/meta-data/iam/security-credentials/")
	if err != nil {
		return fmt.Errorf("aws iam role credentials unavailable: %w", err)
	}
	role := strings.TrimSpace(strings.Split(strings.TrimSpace(roles), "\n")[0])
	if role == "" {
		return errors.New("aws iam role is not attached to this instance")
	}
	raw, err := get("/latest/meta-data/iam/security-credentials/" + role)
	if err != nil {
		return err
	}
	var creds struct {
		AccessKeyID     string `json:"AccessKeyId"`
		SecretAccessKey string `json:"SecretAccessKey"`
		Token           string `json:"Token"`
	}
	if err = json.Unmarshal([]byte(raw), &creds); err != nil {
		return err
	}
	if creds.AccessKeyID == "" || creds.SecretAccessKey == "" {
		return errors.New("aws iam role returned empty credentials")
	}
	b.accessKeyID, b.secretAccessKey, b.sessionToken = creds.AccessKeyID, creds.SecretAccessKey, creds.Token
	return nil
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func hmacSHA256(key []byte, data string) []byte {
	mac := hmac.New(sha256.New, key)
	mac.Write([]byte(data))
	return mac.Sum(nil)
}

// sign 使用 AWS Signature Version 4 为请求签名。
func (b *awsSmBackend) sign(req *http.Request, payload []byte, now time.Time) {
	amzDate := now.Format("20060102T150405Z")
	dateStamp := now.Format("20060102")
	host := req.URL.Host
	req.Host = host
	req.Header.Set("X-Amz-Date", amzDate)

	headers := map[string]string{
		"content-type": strings.TrimSpace(req.Header.Get("Content-Type")),
		"host":         host,
		"x-amz-date":   amzDate,
		"x-amz-target": strings.TrimSpace(req.Header.Get("X-Amz-Target")),
	}
	if b.sessionToken != "" {
		req.Header.Set("X-Amz-Security-Token", b.sessionToken)
		headers["x-amz-security-token"] = b.sessionToken
	}
	names := make([]string, 0, len(headers))
	for name := range headers {
		names = append(names, name)
	}
	sort.Strings(names)
	var canonicalHeaders strings.Builder
	for _, name := range names {
		canonicalHeaders.WriteString(name + ":" + headers[name] + "\n")
	}
	signedHeaders := strings.Join(names, ";")

	canonicalURI := req.URL.EscapedPath()
	if canonicalURI == "" {
		canonicalURI = "/"
	}
	canonicalRequest := strings.Join([]string{
		req.Method,
		canonicalURI,
		req.URL.Query().Encode(),
		canonicalHeaders.String(),
		signedHeaders,
		sha256Hex(payload),
	}, "\n")

	scope := dateStamp + "/" + b.region + "/secretsmanager/aws4_request"
	stringToSign := "AWS4-HMAC-SHA256\n" + amzDate + "\n" + scope + "\n" + sha256Hex([]byte(canonicalRequest))

	kDate := hmacSHA256([]byte("AWS4"+b.secretAccessKey), dateStamp)
	kRegion := hmacSHA256(kDate, b.region)
	kService := hmacSHA256(kRegion, "secretsmanager")
	kSigning := hmacSHA256(kService, "aws4_request")
	signature := hex.EncodeToString(hmacSHA256(kSigning, stringToSign))

	req.Header.Set("Authorization", fmt.Sprintf(
		"AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s",
		b.accessKeyID, scope, signedHeaders, signature))
}

func (b *awsSmBackend) do(ctx context.Context, action string, payload any, out any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, b.endpoint+"/", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "secretsmanager."+action)
	b.sign(req, body, time.Now().UTC())

	resp, err := b.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close() //nolint:errcheck
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return err
	}
	if resp.StatusCode >= 300 {
		apiErr := &awsAPIError{status: resp.StatusCode}
		var parsed struct {
			Type    string `json:"__type"`
			Message string `json:"message"`
		}
		if json.Unmarshal(data, &parsed) == nil {
			apiErr.kind, apiErr.message = parsed.Type, parsed.Message
		}
		if apiErr.kind == "" {
			apiErr.kind = shortBody(data)
		}
		return apiErr
	}
	if out != nil && len(data) > 0 {
		return json.Unmarshal(data, out)
	}
	return nil
}

func awsIsNotFound(err error) bool {
	var apiErr *awsAPIError
	if errors.As(err, &apiErr) {
		return strings.Contains(apiErr.kind, "ResourceNotFoundException")
	}
	return false
}

func (b *awsSmBackend) Get(ctx context.Context, path string) (string, error) {
	var out struct {
		SecretString *string `json:"SecretString"`
		SecretBinary *string `json:"SecretBinary"`
	}
	err := b.do(ctx, "GetSecretValue", map[string]any{"SecretId": path}, &out)
	if err != nil {
		if awsIsNotFound(err) {
			return "", fmt.Errorf("secret '%s' not found in AWS Secrets Manager", path)
		}
		return "", err
	}
	if out.SecretString != nil {
		return *out.SecretString, nil
	}
	if out.SecretBinary != nil {
		if decoded, err := base64.StdEncoding.DecodeString(*out.SecretBinary); err == nil {
			return string(decoded), nil
		}
	}
	return "", nil
}

func (b *awsSmBackend) Set(ctx context.Context, path string, value string) error {
	err := b.do(ctx, "PutSecretValue", map[string]any{"SecretId": path, "SecretString": value}, nil)
	if err == nil {
		return nil
	}
	if !awsIsNotFound(err) {
		return err
	}
	return b.do(ctx, "CreateSecret", map[string]any{"Name": path, "SecretString": value}, nil)
}

func (b *awsSmBackend) Delete(ctx context.Context, path string) error {
	err := b.do(ctx, "DeleteSecret", map[string]any{"SecretId": path, "ForceDeleteWithoutRecovery": true}, nil)
	if err != nil && awsIsNotFound(err) {
		return nil
	}
	return err
}

func (b *awsSmBackend) List(ctx context.Context, path string) ([]string, error) {
	path = strings.Trim(path, "/")
	var names []string
	nextToken := ""
	for {
		payload := map[string]any{"MaxResults": 100}
		if path != "" {
			payload["Filters"] = []map[string]any{{"Key": "name", "Values": []string{path}}}
		}
		if nextToken != "" {
			payload["NextToken"] = nextToken
		}
		var out struct {
			SecretList []struct {
				Name string `json:"Name"`
			} `json:"SecretList"`
			NextToken string `json:"NextToken"`
		}
		if err := b.do(ctx, "ListSecrets", payload, &out); err != nil {
			return nil, err
		}
		for _, s := range out.SecretList {
			name := s.Name
			if path != "" {
				if !strings.HasPrefix(name, path) {
					continue
				}
				name = strings.TrimPrefix(name, path)
				name = strings.TrimPrefix(name, "/")
				if name == "" {
					continue
				}
			}
			names = append(names, name)
		}
		if out.NextToken == "" {
			break
		}
		nextToken = out.NextToken
	}
	return names, nil
}
