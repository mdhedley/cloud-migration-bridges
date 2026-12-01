package s3adv

import (
	"encoding/xml"
	"time"

	"github.com/mdhedley/cloud-migration-bridges/bridges/internal/gcsstore"
)

const (
	s3XMLNS          = "http://s3.amazonaws.com/doc/2006-03-01/"
	minMultipartPart = 5 * 1024 * 1024 // 5 MiB S3 non-last part minimum
)

type listAllMyBucketsResult struct {
	XMLName xml.Name      `xml:"ListAllMyBucketsResult"`
	Xmlns   string        `xml:"xmlns,attr"`
	Owner   s3OwnerXML    `xml:"Owner"`
	Buckets s3BucketsList `xml:"Buckets"`
}

type s3OwnerXML struct {
	ID          string `xml:"ID"`
	DisplayName string `xml:"DisplayName"`
}

type s3BucketsList struct {
	Bucket []s3BucketXML `xml:"Bucket"`
}

type s3BucketXML struct {
	Name         string `xml:"Name"`
	CreationDate string `xml:"CreationDate"`
}

type listObjectsV2Result struct {
	XMLName               xml.Name      `xml:"ListBucketResult"`
	Xmlns                 string        `xml:"xmlns,attr"`
	Name                  string        `xml:"Name"`
	Prefix                string        `xml:"Prefix"`
	Delimiter             string        `xml:"Delimiter,omitempty"`
	StartAfter            string        `xml:"StartAfter,omitempty"`
	EncodingType          string        `xml:"EncodingType,omitempty"`
	KeyCount              int           `xml:"KeyCount"`
	MaxKeys               int           `xml:"MaxKeys"`
	IsTruncated           bool          `xml:"IsTruncated"`
	ContinuationToken     string        `xml:"ContinuationToken,omitempty"`
	NextContinuationToken string        `xml:"NextContinuationToken,omitempty"`
	Contents              []s3ObjectXML `xml:"Contents"`
	CommonPrefixes        []s3PrefixXML `xml:"CommonPrefixes"`
}

type listObjectsV1Result struct {
	XMLName        xml.Name      `xml:"ListBucketResult"`
	Xmlns          string        `xml:"xmlns,attr"`
	Name           string        `xml:"Name"`
	Prefix         string        `xml:"Prefix"`
	Marker         string        `xml:"Marker"`
	NextMarker     string        `xml:"NextMarker,omitempty"`
	MaxKeys        int           `xml:"MaxKeys"`
	Delimiter      string        `xml:"Delimiter,omitempty"`
	EncodingType   string        `xml:"EncodingType,omitempty"`
	IsTruncated    bool          `xml:"IsTruncated"`
	Contents       []s3ObjectXML `xml:"Contents"`
	CommonPrefixes []s3PrefixXML `xml:"CommonPrefixes"`
}

type listVersionsResult struct {
	XMLName         xml.Name         `xml:"ListVersionsResult"`
	Xmlns           string           `xml:"xmlns,attr"`
	Name            string           `xml:"Name"`
	Prefix          string           `xml:"Prefix"`
	KeyMarker       string           `xml:"KeyMarker"`
	VersionIdMarker string           `xml:"VersionIdMarker"`
	NextKeyMarker   string           `xml:"NextKeyMarker,omitempty"`
	MaxKeys         int              `xml:"MaxKeys"`
	Delimiter       string           `xml:"Delimiter,omitempty"`
	EncodingType    string           `xml:"EncodingType,omitempty"`
	IsTruncated     bool             `xml:"IsTruncated"`
	Version         []s3VersionXML   `xml:"Version"`
	DeleteMarker    []s3DelMarkerXML `xml:"DeleteMarker"`
	CommonPrefixes  []s3PrefixXML    `xml:"CommonPrefixes"`
}

type s3VersionXML struct {
	Key          string     `xml:"Key"`
	VersionId    string     `xml:"VersionId"`
	IsLatest     bool       `xml:"IsLatest"`
	LastModified string     `xml:"LastModified"`
	ETag         string     `xml:"ETag"`
	Size         int64      `xml:"Size"`
	StorageClass string     `xml:"StorageClass"`
	Owner        s3OwnerXML `xml:"Owner"`
}

type s3DelMarkerXML struct {
	Key          string     `xml:"Key"`
	VersionId    string     `xml:"VersionId"`
	IsLatest     bool       `xml:"IsLatest"`
	LastModified string     `xml:"LastModified"`
	Owner        s3OwnerXML `xml:"Owner"`
}

type s3ObjectXML struct {
	Key          string     `xml:"Key"`
	LastModified string     `xml:"LastModified"`
	ETag         string     `xml:"ETag"`
	Size         int64      `xml:"Size"`
	StorageClass string     `xml:"StorageClass"`
	Owner        s3OwnerXML `xml:"Owner"`
}

type s3PrefixXML struct {
	Prefix string `xml:"Prefix"`
}

type deleteObjectsRequest struct {
	XMLName xml.Name          `xml:"Delete"`
	Quiet   bool              `xml:"Quiet"`
	Objects []deleteObjectRef `xml:"Object"`
}

type deleteObjectRef struct {
	Key       string `xml:"Key"`
	VersionId string `xml:"VersionId"`
}

type deleteResultXML struct {
	XMLName xml.Name          `xml:"DeleteResult"`
	Xmlns   string            `xml:"xmlns,attr"`
	Deleted []deletedEntryXML `xml:"Deleted"`
	Errors  []deleteErrorXML  `xml:"Error"`
}

type deletedEntryXML struct {
	Key                   string `xml:"Key"`
	VersionId             string `xml:"VersionId,omitempty"`
	DeleteMarker          bool   `xml:"DeleteMarker,omitempty"`
	DeleteMarkerVersionId string `xml:"DeleteMarkerVersionId,omitempty"`
}

type deleteErrorXML struct {
	Key       string `xml:"Key"`
	VersionId string `xml:"VersionId,omitempty"`
	Code      string `xml:"Code"`
	Message   string `xml:"Message"`
}

type initiateMultipartResult struct {
	XMLName  xml.Name `xml:"InitiateMultipartUploadResult"`
	Xmlns    string   `xml:"xmlns,attr"`
	Bucket   string   `xml:"Bucket"`
	Key      string   `xml:"Key"`
	UploadId string   `xml:"UploadId"`
}

type completeMultipartRequest struct {
	XMLName xml.Name          `xml:"CompleteMultipartUpload"`
	Parts   []completedPartIn `xml:"Part"`
}

type completedPartIn struct {
	PartNumber int    `xml:"PartNumber"`
	ETag       string `xml:"ETag"`
}

type completeMultipartResult struct {
	XMLName        xml.Name `xml:"CompleteMultipartUploadResult"`
	Xmlns          string   `xml:"xmlns,attr"`
	Location       string   `xml:"Location"`
	Bucket         string   `xml:"Bucket"`
	Key            string   `xml:"Key"`
	ETag           string   `xml:"ETag"`
	ChecksumCRC32  string   `xml:"ChecksumCRC32,omitempty"`
	ChecksumCRC32C string   `xml:"ChecksumCRC32C,omitempty"`
	ChecksumSHA1   string   `xml:"ChecksumSHA1,omitempty"`
	ChecksumSHA256 string   `xml:"ChecksumSHA256,omitempty"`
}

type copyObjectResult struct {
	XMLName      xml.Name `xml:"CopyObjectResult"`
	Xmlns        string   `xml:"xmlns,attr"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

type copyPartResult struct {
	XMLName      xml.Name `xml:"CopyPartResult"`
	Xmlns        string   `xml:"xmlns,attr"`
	LastModified string   `xml:"LastModified"`
	ETag         string   `xml:"ETag"`
}

type listPartsResult struct {
	XMLName              xml.Name    `xml:"ListPartsResult"`
	Xmlns                string      `xml:"xmlns,attr"`
	Bucket               string      `xml:"Bucket"`
	Key                  string      `xml:"Key"`
	UploadId             string      `xml:"UploadId"`
	StorageClass         string      `xml:"StorageClass"`
	PartNumberMarker     int         `xml:"PartNumberMarker"`
	NextPartNumberMarker int         `xml:"NextPartNumberMarker"`
	MaxParts             int         `xml:"MaxParts"`
	IsTruncated          bool        `xml:"IsTruncated"`
	Parts                []s3PartXML `xml:"Part"`
}

type s3PartXML struct {
	PartNumber   int    `xml:"PartNumber"`
	LastModified string `xml:"LastModified"`
	ETag         string `xml:"ETag"`
	Size         int64  `xml:"Size"`
}

type listMultipartUploadsResult struct {
	XMLName     xml.Name        `xml:"ListMultipartUploadsResult"`
	Xmlns       string          `xml:"xmlns,attr"`
	Bucket      string          `xml:"Bucket"`
	IsTruncated bool            `xml:"IsTruncated"`
	Uploads     []s3UploadEntry `xml:"Upload"`
}

type s3UploadEntry struct {
	Key          string `xml:"Key"`
	UploadId     string `xml:"UploadId"`
	StorageClass string `xml:"StorageClass"`
	Initiated    string `xml:"Initiated"`
}

type taggingXML struct {
	XMLName xml.Name  `xml:"Tagging"`
	Xmlns   string    `xml:"xmlns,attr,omitempty"`
	TagSet  tagSetXML `xml:"TagSet"`
}

type tagSetXML struct {
	Tag []tagXML `xml:"Tag"`
}

type tagXML struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

type versioningConfigXML struct {
	XMLName xml.Name `xml:"VersioningConfiguration"`
	Xmlns   string   `xml:"xmlns,attr,omitempty"`
	Status  string   `xml:"Status,omitempty"`
}

type objectLockConfigXML struct {
	XMLName           xml.Name           `xml:"ObjectLockConfiguration"`
	Xmlns             string             `xml:"xmlns,attr,omitempty"`
	ObjectLockEnabled string             `xml:"ObjectLockEnabled"`
	Rule              *objectLockRuleXML `xml:"Rule,omitempty"`
}

type objectLockRuleXML struct {
	DefaultRetention *defaultRetentionXML `xml:"DefaultRetention,omitempty"`
}

type defaultRetentionXML struct {
	Mode  string `xml:"Mode,omitempty"`
	Days  int    `xml:"Days,omitempty"`
	Years int    `xml:"Years,omitempty"`
}

type objectRetentionXML struct {
	XMLName         xml.Name `xml:"Retention"`
	Xmlns           string   `xml:"xmlns,attr,omitempty"`
	Mode            string   `xml:"Mode"`
	RetainUntilDate string   `xml:"RetainUntilDate"`
}

type objectLegalHoldXML struct {
	XMLName xml.Name `xml:"LegalHold"`
	Xmlns   string   `xml:"xmlns,attr,omitempty"`
	Status  string   `xml:"Status"`
}

type multipartPart struct {
	PartNumber  int
	StagingName string
	ETag        string
	Size        int64
	Updated     time.Time
}

type multipartUpload struct {
	UploadID          string
	Bucket            string
	Key               string
	ContentType       string
	StorageClass      string
	Metadata          map[string]string
	Tags              map[string]string
	ChecksumAlgorithm string
	Retention         *gcsstore.ObjectRetention
	LegalHold         bool
	Initiated         time.Time
	Parts             map[int]multipartPart
}
