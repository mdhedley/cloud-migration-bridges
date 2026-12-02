package main

import (
	"context"
	"fmt"
	"os"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

func main() {
	endpoint := os.Getenv("AWS_ENDPOINT_URL_DYNAMODB")
	if endpoint == "" {
		endpoint = "http://127.0.0.1:8081"
	}
	table := os.Getenv("DDB_TABLE")
	if table == "" {
		table = "Orders"
	}
	pk := os.Getenv("QUICKSTART_RUN_ID")
	if pk == "" {
		pk = "qs-go-1"
	}
	ak := os.Getenv("AWS_ACCESS_KEY_ID")
	if ak == "" {
		ak = "test"
	}
	sk := os.Getenv("AWS_SECRET_ACCESS_KEY")
	if sk == "" {
		sk = "test"
	}
	st := os.Getenv("AWS_SESSION_TOKEN")
	region := os.Getenv("AWS_DEFAULT_REGION")
	if region == "" {
		region = "us-east-1"
	}
	ctx := context.Background()
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithRegion(region),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider(ak, sk, st)),
	)
	if err != nil {
		panic(err)
	}
	ddb := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoint) })
	if _, err := ddb.PutItem(ctx, &dynamodb.PutItemInput{
		TableName: aws.String(table),
		Item: map[string]types.AttributeValue{
			"PK":  &types.AttributeValueMemberS{Value: pk},
			"SK":  &types.AttributeValueMemberS{Value: "v1"},
			"msg": &types.AttributeValueMemberS{Value: "hello-go"},
		},
	}); err != nil {
		panic(err)
	}
	got, err := ddb.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: aws.String(table),
		Key: map[string]types.AttributeValue{
			"PK": &types.AttributeValueMemberS{Value: pk},
			"SK": &types.AttributeValueMemberS{Value: "v1"},
		},
	})
	if err != nil {
		panic(err)
	}
	msg := got.Item["msg"].(*types.AttributeValueMemberS).Value
	if msg != "hello-go" {
		panic("unexpected msg: " + msg)
	}
	fmt.Printf("go-dynamodb: ok (%s)\n", msg)
}
