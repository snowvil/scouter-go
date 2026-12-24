# Pulse Kafka TLS·SCRAM-SHA-512 검증 (2026-12-24)

기존 옵션만 쓰는 평문 송신은 구현 전과 같았고, TLS·SCRAM을 켠 송신은 실제 Kafka 4.0.0에서 보낸 건수와 소비한 건수가 일치했다. 시험과 독립 검토에서 찾은 결함(비밀번호 노출, 재로그인 반복 등)은 고쳤다. acks=0에서는 broker가 거부한 전송이 `SentRecords`로 세어지는 한계가 남는다(아래 "acks=0의 한계").

## 조건

| 항목 | 값 |
|---|---|
| 코드 | `98cbbee` 위에 독립 검토의 수정을 더한 작업 트리(이하 최종 코드). 비교 기준은 구현 전 `0b48ea9` |
| broker | 공식 Apache Kafka 4.0.0(배포본 SHA-512 확인), KRaft 단일 노드, heap 512MiB, JDK 18, loopback |
| listener | PLAINTEXT, SASL_PLAINTEXT, SSL, SASL_SSL, SASL_SSL(`connections.max.reauth.ms=5000`), SSL(인증서 이름이 접속 주소와 다름). `StandardAuthorizer` |
| 부하 | `scouter-replay` 200 tx/s, 10초(XLog 2000건과 profile 약 550건), partition 3개, `ext_plugin_pulse_enable_spring_uri_filter=false`. 합성 값이며 성능 측정이 아니다 |
| 장비 | macOS arm64 개발 장비, Go 1.27.5. 다른 작업과 자원을 나눠 썼다 |
| 도구 | `scripts/kafka-security.py`. 계정·CA·인증서는 실행마다 임의 값으로 만든다 |

```sh
go build -o BIN/ ./cmd/scouter-go ./cmd/scouter-replay
go test -c -o BIN/kafka.test ./internal/pulse/kafka
export KAFKA_LOCAL_HOME=<Kafka 4.0.0 배포본>
python3 scripts/kafka-security.py --dir D up
python3 scripts/kafka-security.py --dir D run --bin BIN     # 전체, 또는 시나리오 이름
python3 scripts/kafka-security.py --dir D down
```

## 실제 Kafka 결과

`bytes`는 Go producer 시험이고, 나머지는 `scouter-go` 실행 파일로 UDP 수집부터 Java consumer의 소비까지 확인했다.

| 시나리오 | 코드 | 결과 |
|---|---|---|
| `bytes`: SCRAM, TLS, TLS+SCRAM × acks 0, 1 | 최종 | 6개 모두 300건 도착. partition·key·value·header bytes와 순서 일치 |
| `plain`: 새 옵션 없음, acks=0 | 최종 | 보냄 2562 = 소비 2562 |
| `plain`: 구현 전 실행 파일 | `0b48ea9` | 보냄 2552 = 소비 2552. metadata 갱신 2회, 전송 연결 1회로 최종 코드와 같음 |
| `both`: TLS+SCRAM, acks=0 | 최종 | 보냄 2552 = 소비 2552 |
| `scram`(acks=1), `tls_only`(acks=0) | 최종 | 2552 = 2552, 2562 = 2562 |
| `wrong_password` | 최종 | 전송 0, 소비 0, 2546건 모두 `Failed`. 로그인 간격은 0.42초에서 시작해 약 1.3초로 유지. 오류는 `SASL_AUTHENTICATION_FAILED` |
| `wrong_ca`, `wrong_host` | 최종 | 전송 0, 소비 0, 모두 `Failed`. 인증서 검증 오류가 로그에 나옴 |
| `tls_to_plain`: TLS를 켰는데 broker는 평문 | 최종 | 전송 0, 소비 0. 평문으로 되돌아가지 않음 |
| `reauth0`, `reauth1`: 5초 수명으로 20초 전송, 7초 쉼, 6초 전송 | 최종 | acks=0은 6605 = 6605, acks=1은 6609 = 6609. 실패 0, 전송 연결 각 7회 |
| `broker_restart`: TLS+SCRAM, acks=1, 전송 중 재시작 | 최종 | listener가 열린 뒤 0.93초에 전송 재개. 멈춘 동안 3447건 `Failed`, 회복 뒤 실패 0. 보냄 5443 = 소비 5443 |

- 전송이 거부되는 동안에도 Scouter 수집·저장은 정상이었다. 보낸 XLog 2000건이 모두 조회됐다.
- 모든 실행에서 계정 비밀번호는 표준 출력, 로그 파일, `/health`에 나오지 않았다.
- `reauth0`이 유실을 잡는지 보려고 `98cbbee`에서 만료 전 재연결만 끈 임시 빌드로도 실행했다. `Sent` 6636건 중 6614건만 도착해 22건이 조용히 유실됐다.

## 권한이 부족한 topic과 재로그인

meta topic만 권한이 부족하고 profile topic은 쓸 수 있는 상태다(TLS+SCRAM). 로그인/초는 전송 시작 뒤 약 8초의 평균이며 전송용 + metadata용이다.

| meta topic ACL | acks | 코드 | 로그인/초 | Sent | Failed | 소비 meta | 소비 profile | 도착하지 않은 Sent |
|---|---:|---|---|---:|---:|---:|---|---:|
| Describe만 | 0 | `71c69a5` | 22.4 + 8.3 | 1871 | 680 | 0 | 189 / 552 | 1682 |
| Describe만 | 0 | 최종 | 1.4 + 1.4 | 1002 | 1560 | 0 | 74 / 562 | 928 |
| Describe만 | 1 | `71c69a5` | 0.1 + 0.2 | 546 | 2000 | 0 | 546 / 546 | 0 |
| Describe만 | 1 | 최종 | 0.1 + 0.2 | 552 | 2000 | 0 | 552 / 552 | 0 |
| 없음 | 0 | `71c69a5` | 0.1 + 9.5 | 552 | 2000 | 0 | 552 / 552 | 0 |
| 없음 | 0 | 최종 | 0.1 + 1.5 | 552 | 2000 | 0 | 552 / 552 | 0 |
| 없음 | 1 | `71c69a5` | 0.1 + 9.5 | 552 | 2000 | 0 | 552 / 552 | 0 |
| 없음 | 1 | 최종 | 0.1 + 1.5 | 562 | 2000 | 0 | 562 / 562 | 0 |

설정한 partition 수(5)가 topic의 실제 partition 수(3)보다 많을 때(`few_partitions`, acks=1)는 다음과 같다. 없는 partition의 record는 `Failed`이고 나머지는 모두 도착했다.

| 코드 | 로그인/초 | Sent = 소비 | Failed |
|---|---|---:|---:|
| `98cbbee` | 0.1 + 9.6 | 1497 | 1049 |
| 최종 | 0.1 + 1.4 | 1497 | 1055 |

로그인이나 metadata 조회에 성공할 때마다 재시도 간격이 처음으로 돌아가던 것이 원인이다. 이제 간격이 최대 1초까지 늘어나고, 조회가 끝난 때부터 센다. 평문 연결의 간격은 바꾸지 않았다.

### acks=0의 한계

- Describe만 있고 Write가 없으면 broker는 응답 없이 연결을 끊는다. 권한 오류는 로그에 나오지 않고 `produce.request ... broken pipe`만 보인다.
- 끊기기 전에 쓴 record는 도착하지 않아도 `SentRecords`로 센다.
- 같은 연결을 쓰는 권한 있는 topic도 함께 유실된다. 수정 뒤에는 재연결을 기다리는 동안 기한을 넘기는 record가 더해져 이 유실이 늘었다(552건 중 363건에서 562건 중 488건).
- acks=1이면 `TOPIC_AUTHORIZATION_FAILED`가 로그에 나오고 다른 topic은 영향을 받지 않는다. 권한 설정을 확인할 때는 acks=1을 쓴다.

## 찾아 고친 결함과 회귀 시험

| 결함 | 회귀 시험 | 실패를 확인한 이전 코드 |
|---|---|---|
| `scouter.conf`의 `${...}`로 비밀번호 환경 변수를 설정 값에 넣어 Client가 읽을 수 있었다 | `TestConfCannotReadPulsePassword` | `71c69a5` |
| 로그인 직후 끊기는 연결을 backoff 없이 다시 맺었다 | `TestConnectionClosedAfterLoginIsRedialledWithBackoff` | `71c69a5` |
| leader 없는 topic이 있으면 100ms마다 새로 로그인해 metadata를 조회했다 | `TestMissingLeaderSlowsMetadataRefresh/topic` | `71c69a5` |
| topic의 일부 partition만 leader가 없을 때도 같았다 | `TestMissingLeaderSlowsMetadataRefresh/partition` | `98cbbee` |
| 거절 응답이 재시도 간격보다 늦으면 쉬지 않고 다시 로그인했다 | `TestSlowRefusalIsStillFollowedByAPause` | `98cbbee` |
| SCRAM challenge의 크기 상한이 없고 반복 횟수 상한이 높았다(이제 4KiB, 100,000회) | `TestScramRejectsChallenge` | `98cbbee` |
| CA 파일의 깨진 인증서를 조용히 건너뛰었다 | `TestPulseSecurityFlags` | `98cbbee` |
| Pulse를 꺼도 보안 옵션의 파일이 없으면 서버가 뜨지 않았다 | `TestPulseSecurityStartup` | `98cbbee` |

재로그인 시험은 평문의 간격이 그대로인 것도 확인한다(늦은 거절 시험은 SCRAM만). `TestEstablishedConnectionIsRedialledAtOnce`는 오래 쓴 연결이 끊기면 기다리지 않고 다시 맺는지 본다.

## 독립 검토 뒤 추가 수정

`4ed5892`에 대한 두 번째 독립 검토의 지적을 고쳤다. 아래 "수정 뒤"는 그 코드다. 모두 TLS나 SCRAM을 켰을 때만 적용된다(Pulse 설정이 없을 때의 경고 제외).

| 지적 | 수정 | 회귀 시험 |
|---|---|---|
| 로그인·접속 거부가 이어지면 밀린 batch를 깰 때마다 모든 job과 다시 비교해 CPU를 한 코어 가까이 썼다 | 큐가 찬 broker의 batch는 job으로 묶지 않고 보류한다 | `TestBlockedBrokerBacklogIsNotRescanned`(비교 횟수) 등 `TestBlockedBroker*` 5개 |
| 읽지 않는 상대와의 TLS 연결을 닫을 때 close_notify로 최대 5초 멈출 수 있었다 | 오류·강제 종료 때는 TCP를 바로 닫는다 | `TestFailedTLSConnectionClosesAtOnce`(수정 전 5.0초) |
| produce timeout이 1초 아래면 재로그인 대기가 전송 기한보다 길었다 | 재시도 간격의 상한을 전송 기한의 절반으로 제한한다. 기본값은 그대로다 | `TestSecuredBackoffStaysBelowDeliveryTimeout` |
| Pulse 설정이 없으면 보안 옵션을 알림 없이 무시했다 | 기동할 때 `WARNING` 한 줄 | `TestPulseSecurityWithoutPulse` |
| 평문 기본값, DNS 이름의 정상 TLS, SASL 응답 길이 시험이 없었다 | 시험 추가 | `TestPlaintextDefaultsUnchanged`, `TestTLSVerifiesDNSName`, `TestSaslResponseLengths` |

CPU는 record 4000건/s(700B), partition 60개, 9초 동안의 process CPU 시간이다. 가짜 broker와 부하 생성이 포함되고, 다른 작업이 함께 돌던 macOS 개발 장비에서 한 번씩 쟀다.

| 상황 | 평문 `4ed5892` | 평문 수정 뒤 | SCRAM `4ed5892` | SCRAM 수정 뒤 |
|---|---:|---:|---:|---:|
| broker 2대 중 1대 거부(평문은 접속 거부) | 1.35초 | 1.36초 | 8.93초 | 1.77초 |
| 1대뿐인 broker가 내려감 | 0.95초 | 0.91초 | 7.64초 | 0.49초 |
| 처음부터 비밀번호가 틀림 | - | - | 1.59초 | 1.83초 |
| 정상 | - | - | - | 1.03초 |

처음부터 비밀번호가 틀리면 leader를 모르는 상태라 보류 경로를 타지 않는다. 비용이 작아 바꾸지 않았다.

평문에서는 한 요청에 들어가지 않는 큰 batch 뒤의 작은 batch가 같은 partition에서 먼저 나갈 수 있다. 구현 전부터 있던 동작이라 바꾸지 않았고, TLS나 SCRAM을 켠 경우에는 `TestBlockedBrokerKeepsOrderAroundLargeBatches`가 순서를 확인한다.

실제 Kafka 4.0.0에서 수정 뒤 다시 확인한 결과(위와 같은 조건):

| 시나리오 | 결과 |
|---|---|
| `bytes` | 6개 조합 모두 300건 도착, bytes와 순서 일치 |
| `plain`(acks=0) | 보냄 2552 = 소비 2552. metadata 갱신 2회, 전송 연결 1회로 이전과 같음 |
| `both`(acks=0) | 보냄 2552 = 소비 2552 |
| `wrong_password` | 전송 0, 소비 0, 2552건 모두 `Failed`. 로그인 간격 0.42초에서 약 1.3초 |
| `broker_restart`(TLS+SCRAM, acks=1) | listener가 열린 뒤 0.57초에 전송 재개. 멈춘 동안의 record 5324건 `Failed`, 회복 뒤 실패 0. 보냄 3596 = 소비 3596. 멈춘 시간이 실행마다 달라 `Failed` 수는 위 표와 비교할 수 없다 |

## 표준 검증

최종 코드에서 `SCOUTER_SOURCE`에 고정 Scouter 원본을 지정하고 순서대로 실행했다(`GOMAXPROCS=2`).

| 명령 | 결과 |
|---|---|
| `gofmt -l internal cmd`, `go vet ./...`, `go build ./...` | PASS |
| `go test -race -count=1 ./internal/pulse/... ./cmd/scouter-go ./internal/server` | PASS, race 보고 없음 |
| `go test -count=1 ./...` | 한 번의 실행으로 모든 package PASS |
| `make public-check` | PASS. 로컬 deny list가 없어 일반 규칙만 검사했다 |

"독립 검토 뒤 추가 수정"의 코드에서도 같은 명령을 다시 실행해 모두 PASS했다. 기존 시험 파일과 golden은 고치지 않았다.

실제 broker 시험(`TestRealBroker*`)은 `go test ./...`에서는 skip된다. 위 `bytes`는 따로 실행한 것이다.

평문 송신 bytes는 구현 전 코드로 기록한 golden과 `TestPlaintextWireUnchanged`가 비교한다. producer를 닫고 연결이 EOF로 끝날 때까지 읽으므로 뒤늦은 요청도 잡는다(종료 직전에 요청을 하나 더 보내는 변형에서 실패함을 확인했다). 같은 시험과 golden은 `0b48ea9` 소스에서도 통과한다. golden은 다시 기록하지 않았다.

## 실행하지 않은 것

- 운영 Kafka, broker가 여러 대인 실제 cluster(가짜 broker 두 대로만 확인), Kafka 4.0.0 이외 버전의 실제 broker. 이전 버전의 평문 경로는 golden의 pre-2.4 사례로만 확인했다.
- 시스템 신뢰 저장소로 검증되는 공개 CA 인증서. DNS 이름으로 접속하는 정상 경로는 가짜 broker로만 확인했다.
- 실제 broker에서 평문 연결의 권한 거부와 재시작.
- Linux, 장시간 부하, 정상 상태에서 TLS 암호화의 CPU 비용.
- `make race` 전체, `make fuzz`, Java oracle과 실제 Agent 상호운용. 이번 변경은 Pulse Kafka 송신과 설정 읽기에 한정된다.
