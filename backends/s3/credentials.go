package s3

import (
	"bytes"
	"os"
	"time"

	"github.com/minio/minio-go/v7/pkg/credentials"
)

// FileSecretsCredentials implements Minio's [credentials.Provider],
// allowing to read credentials from files such as Kubernetes or Docker secrets, as described in
// https://kubernetes.io/docs/tasks/inject-data-application/distribute-credentials-secure
// and https://docs.docker.com/engine/swarm/secrets.
//
// It supports an empty SessionTokenFile.
type FileSecretsCredentials struct {
	credentials.Expiry

	// Static AccessKey value, AccessKey is ignored if AccessKeyFile is set.
	AccessKey string
	// Path to the file containing the access key,
	// e.g. /etc/s3-secrets/access-key.
	AccessKeyFile string

	// Static SecretKey value, SecretKey is ignored if SecretKeyFile is set.
	SecretKey string
	// Path to the file containing the secret key,
	// e.g. /etc/s3-secrets/secret-key.
	SecretKeyFile string

	// Static SessionToken value, SessionToken is ignored if SessionTokenFile is
	// set.
	SessionToken string
	// Optional path to the file containing the session token if any,
	// e.g. /etc/s3-secrets/session-token.
	SessionTokenFile string

	// Time between each secrets retrieval.
	RefreshInterval time.Duration
}

// Retrieve implements credentials.Provider.
// It reads files pointed to by p.AccessKeyFilename and p.SecretKeyFilename.
func (c *FileSecretsCredentials) Retrieve() (credentials.Value, error) {
	return c.RetrieveWithCredContext(nil)
}

// RetrieveWithCredContext implements credentials.Provider. It reads files
// pointed to by c.AccessKeyFile, c.SecretKeyFile and c.SessionTokenFile,
// falling back to c.AccessKey, c.SecretKey and c.SessionToken when no filename
// is supplied. The [*credentials.CredContext] argument is ignored.
func (c *FileSecretsCredentials) RetrieveWithCredContext(*credentials.CredContext) (credentials.Value, error) {
	creds := credentials.Value{}
	if c.AccessKeyFile != "" {
		b, err := os.ReadFile(c.AccessKeyFile)
		if err != nil {
			return credentials.Value{}, err
		}
		creds.AccessKeyID = string(bytes.TrimSpace(b))
	} else {
		creds.AccessKeyID = c.AccessKey
	}

	if c.SecretKeyFile != "" {
		b, err := os.ReadFile(c.SecretKeyFile)
		if err != nil {
			return credentials.Value{}, err
		}
		creds.SecretAccessKey = string(bytes.TrimSpace(b))
	} else {
		creds.SecretAccessKey = c.SecretKey
	}

	if c.SessionTokenFile != "" {
		b, err := os.ReadFile(c.SessionTokenFile)
		if err != nil {
			return credentials.Value{}, err
		}
		creds.SessionToken = string(bytes.TrimSpace(b))
	} else {
		creds.SessionToken = c.SessionToken
	}

	c.SetExpiration(time.Now().Add(c.RefreshInterval), -1)
	return creds, nil
}

var _ credentials.Provider = new(FileSecretsCredentials)
