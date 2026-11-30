# Serverless Event-Envelope & ASL Conformance Corpus — Third-Party Notices

This directory (`conformance/asl-and-events/`) enforces the Clean-Room License Firewall defined in [GOVERNANCE.md](../../GOVERNANCE.md) and [`docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md`](../../docs/architecture/09-adversarial-battle-testing-and-chaos-gauntlets.md) (§7).

## Allowed & Prohibited Licenses

- **Allowed SPDX Licenses:** `Apache-2.0`, `MIT`, `MIT-0`, `BSD-3-Clause`
- **Strictly Prohibited:** `AGPL-3.0`, `GPL-*`, `LGPL-*`, `SSPL-*`, `BSL-*`

[`import_asl_and_events.py`](import_asl_and_events.py) validates every configured upstream source against the SPDX allowlist and pinned 40-character commit SHA before importing or verifying any fixtures.

## Pinned Upstream Repositories

| Upstream Repository | SPDX License | Pinned Commit SHA | Copyright / Attribution | Scope |
|---|---|---|---|---|
| `aws-powertools/powertools-lambda-python` (`https://github.com/aws-powertools/powertools-lambda-python`) | `MIT-0` | `0bbc252e8bebba15057e3a7e9dff73fb6e6725ec` | Copyright 2019 Amazon.com, Inc. or its affiliates. All Rights Reserved. | `tests/events/` (`apiGatewayProxyEvent.json`, `apiGatewayProxyV2Event.json`, `sqsEvent.json`, `snsSqsEvent.json`, `snsEvent.json`, `s3Event.json`, `dynamoStreamEvent.json`, `eventBridgeEvent.json`, `s3EventBridgeNotificationObjectCreatedEvent.json`) |
| `aws-powertools/powertools-lambda-typescript` (`https://github.com/aws-powertools/powertools-lambda-typescript`) | `MIT-0` | `afc9daacf1bdd3f44973bb000652ca4c6da08b19` | Copyright 2021 Amazon.com, Inc. or its affiliates. All Rights Reserved. | TypeScript Lambda event parser schema reference |
| `aws-powertools/powertools-lambda-java` (`https://github.com/aws-powertools/powertools-lambda-java`) | `MIT-0` | `16f8e71a83aaa23c29e509549557a2ffb703edb7` | Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved. | Java Lambda event serialization schema reference |
| `aws-powertools/powertools-lambda-dotnet` (`https://github.com/aws-powertools/powertools-lambda-dotnet`) | `MIT-0` | `75edaa33b1513c5d7e8e20fca7577a20b99c9a71` | Copyright 2019 Amazon.com, Inc. or its affiliates. All Rights Reserved. | .NET Lambda event serialization schema reference |
| `aws/aws-lambda-go` (`https://github.com/aws/aws-lambda-go`) | `Apache-2.0` | `41118539f90fa1989458560031d82a16b3686722` | Copyright 2017 Amazon.com, Inc. or its affiliates. All Rights Reserved. | `events/testdata/` (`apigw-request.json`, `apigw-v2-request-no-authorizer.json`, `sqs-event.json`, `sns-event.json`, `s3-event.json`, `dynamodb-event.json`) |
| `aws-samples/aws-stepfunctions-examples` (`https://github.com/aws-samples/aws-stepfunctions-examples`) | `MIT-0` | `88855b62216b71d45ec7a3fd1e8ec44ff5f0d683` | Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved. | Step Functions ASL state machine corpus (`asl/*.asl.json`) |

## 5-Language Official Handler Type Dependencies

| Language | Package(s) | SPDX License |
|---|---|---|
| Go | `github.com/aws/aws-lambda-go` | `Apache-2.0` |
| Python | `aws-lambda-powertools` | `MIT-0` |
| TypeScript | `@types/aws-lambda`, `typescript`, `tsx` | `MIT`, `Apache-2.0`, `MIT` |
| Java | `com.amazonaws:aws-lambda-java-events`, `com.amazonaws:aws-lambda-java-serialization` | `Apache-2.0` |
| .NET | `Amazon.Lambda.*`, `Microsoft.Azure.Functions.Worker`, `Microsoft.Azure.Functions.Worker.Extensions.Timer`, `Azure.Messaging.ServiceBus` | `Apache-2.0`, `MIT` |

---

## Standard License Texts

### MIT No Attribution (MIT-0)

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

### MIT License

Permission is hereby granted, free of charge, to any person obtaining a copy of this software and associated documentation files (the "Software"), to deal in the Software without restriction, including without limitation the rights to use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies of the Software, and to permit persons to whom the Software is furnished to do so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY, FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE SOFTWARE.

### Apache License 2.0

Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file except in compliance with the License. You may obtain a copy of the License at <http://www.apache.org/licenses/LICENSE-2.0>. Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on an "AS IS", WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the specific language governing permissions and limitations under the License.
