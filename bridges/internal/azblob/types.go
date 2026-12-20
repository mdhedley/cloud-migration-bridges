package azblob

import (
	"encoding/xml"
	"errors"
	"fmt"
	"net"
	"net/url"
	"strings"
)

const DefaultAzureVersion = "2024-11-04"

var (
	errInvalidPageRange   = errors.New("page range must be 512-byte aligned and within blob bounds")
	errInvalidBlockID     = errors.New("invalid base64 block id")
	errInvalidBlobType    = errors.New("invalid blob type for operation")
	errInvalidCopySource  = errors.New("invalid or forbidden copy source URL")
	errAppendPosMismatch  = errors.New("append position condition not met")
	errAppendMaxExceeded  = errors.New("max blob size condition not met")
	errLeaseRequired      = errors.New("lease ID missing")
	errLeaseMismatch      = errors.New("lease ID mismatch")
	errLeaseAlreadyLocked = errors.New("lease already present")
	errLeaseNotPresent    = errors.New("lease not present")
	errLeaseBroken        = errors.New("lease already broken")
)

type blobKind string

const (
	blobKindBlock  blobKind = "BlockBlob"
	blobKindPage   blobKind = "PageBlob"
	blobKindAppend blobKind = "AppendBlob"
)

type enumerationResultsContainers struct {
	XMLName         xml.Name      `xml:"EnumerationResults"`
	ServiceEndpoint string        `xml:"ServiceEndpoint,attr"`
	Prefix          string        `xml:"Prefix,omitempty"`
	Marker          string        `xml:"Marker,omitempty"`
	MaxResults      int           `xml:"MaxResults,omitempty"`
	Containers      containersXML `xml:"Containers"`
	NextMarker      string        `xml:"NextMarker"`
}

type containersXML struct {
	Container []containerItemXML `xml:"Container"`
}

type containerItemXML struct {
	Name       string                 `xml:"Name"`
	Properties containerPropertiesXML `xml:"Properties"`
}

type containerPropertiesXML struct {
	LastModified string `xml:"Last-Modified"`
	ETag         string `xml:"Etag"`
	LeaseStatus  string `xml:"LeaseStatus"`
	LeaseState   string `xml:"LeaseState"`
}

type enumerationResultsBlobs struct {
	XMLName         xml.Name `xml:"EnumerationResults"`
	ServiceEndpoint string   `xml:"ServiceEndpoint,attr"`
	ContainerName   string   `xml:"ContainerName,attr"`
	Prefix          string   `xml:"Prefix,omitempty"`
	Marker          string   `xml:"Marker,omitempty"`
	MaxResults      int      `xml:"MaxResults,omitempty"`
	Delimiter       string   `xml:"Delimiter,omitempty"`
	Blobs           blobsXML `xml:"Blobs"`
	NextMarker      string   `xml:"NextMarker"`
}

type blobsXML struct {
	Blob       []blobItemXML   `xml:"Blob"`
	BlobPrefix []blobPrefixXML `xml:"BlobPrefix"`
}

type blobPrefixXML struct {
	Name string `xml:"Name"`
}

type blobItemXML struct {
	Name       string            `xml:"Name"`
	Snapshot   string            `xml:"Snapshot,omitempty"`
	Properties blobPropertiesXML `xml:"Properties"`
	Metadata   *rawMetadataXML   `xml:"Metadata,omitempty"`
	Tags       *taggingXML       `xml:"Tags,omitempty"`
}

type blobPropertiesXML struct {
	CreationTime    string `xml:"Creation-Time,omitempty"`
	LastModified    string `xml:"Last-Modified"`
	ETag            string `xml:"Etag"`
	ContentLength   int64  `xml:"Content-Length"`
	ContentType     string `xml:"Content-Type"`
	ContentMD5      string `xml:"Content-MD5,omitempty"`
	BlobType        string `xml:"BlobType"`
	AccessTier      string `xml:"AccessTier,omitempty"`
	LeaseStatus     string `xml:"LeaseStatus"`
	LeaseState      string `xml:"LeaseState"`
	ServerEncrypted bool   `xml:"ServerEncrypted"`
}

type rawMetadataXML struct {
	Entries []xmlEntry
}

type xmlEntry struct {
	Key   string
	Value string
}

func (m rawMetadataXML) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	if err := e.EncodeToken(start); err != nil {
		return err
	}
	for _, entry := range m.Entries {
		el := xml.StartElement{Name: xml.Name{Local: entry.Key}}
		if err := e.EncodeElement(entry.Value, el); err != nil {
			return err
		}
	}
	return e.EncodeToken(start.End())
}

type blockListXML struct {
	XMLName xml.Name   `xml:"BlockList"`
	Items   []blockRef `xml:",any"`
}

type blockRef struct {
	XMLName xml.Name
	ID      string `xml:",chardata"`
}

type blockListResponseXML struct {
	XMLName           xml.Name        `xml:"BlockList"`
	CommittedBlocks   blockSectionXML `xml:"CommittedBlocks"`
	UncommittedBlocks blockSectionXML `xml:"UncommittedBlocks"`
}

type blockSectionXML struct {
	Block []blockEntryXML `xml:"Block"`
}

type blockEntryXML struct {
	Name string `xml:"Name"`
	Size int64  `xml:"Size"`
}

type pageListXML struct {
	XMLName    xml.Name       `xml:"PageList"`
	PageRanges []pageRangeXML `xml:"PageRange"`
}

type pageRangeXML struct {
	Start int64 `xml:"Start"`
	End   int64 `xml:"End"`
}

type taggingXML struct {
	XMLName xml.Name  `xml:"Tags"`
	TagSet  tagSetXML `xml:"TagSet"`
}

type tagSetXML struct {
	Tag []tagXML `xml:"Tag"`
}

type tagXML struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

// ValidateCopySourceURL prevents SSRF by rejecting metadata endpoints, private RFC1918
// targets (except explicit loopback bridge endpoints), and disallowed schemes.
func ValidateCopySourceURL(rawURL string, allowedHosts map[string]bool) error {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errInvalidCopySource
	}
	host := strings.ToLower(u.Hostname())
	if allowedHosts[host] || allowedHosts[strings.ToLower(u.Host)] {
		return nil
	}
	if host == "metadata.google.internal" || host == "169.254.169.254" || strings.HasSuffix(host, ".internal") {
		return fmt.Errorf("%w: metadata or internal host blocked", errInvalidCopySource)
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsUnspecified() || ip.IsMulticast() {
			return fmt.Errorf("%w: non-routable IP blocked", errInvalidCopySource)
		}
		if ip.IsPrivate() {
			return fmt.Errorf("%w: private IP blocked", errInvalidCopySource)
		}
	}
	return nil
}

func azureTierToGCSStorageClass(tier string) (string, bool) {
	switch strings.ToLower(strings.TrimSpace(tier)) {
	case "hot":
		return "STANDARD", true
	case "cool":
		return "NEARLINE", true
	case "cold":
		return "COLDLINE", true
	case "archive":
		return "ARCHIVE", true
	default:
		return "", false
	}
}

func gcsStorageClassToAzureTier(sc string) string {
	switch strings.ToUpper(strings.TrimSpace(sc)) {
	case "NEARLINE":
		return "Cool"
	case "COLDLINE":
		return "Cold"
	case "ARCHIVE":
		return "Archive"
	default:
		return "Hot"
	}
}
