# Simple C++ websocket client performance benchmark

간단한 C++ 웹소켓 클라이언트 성능측정이다.

libwebsocket의 benchmark를 참고했다. 샘플 웹소켓 서버를 두고, 해당 서버에 메시지를 보내고 echo 응답을 받는 횟수를 측정했다.

일부 라이브러리는 async runtime, event loop 구현체들을 포함한다.

## TL;DR; 결과

2026-12-24, 컴퓨터 한 대(AMD Ryzen 5 5560U, Fedora, kernel 7.3.3, GCC 16.2), loopback, 커밋 `884063c`. 서버는 CPU 2, 클라이언트는 CPU 4에 고정했고, 다른 작업은 systemd cgroup으로 다른 코어로 옮겼다([코어 격리](#코어-격리)). `nf_conntrack_buckets=8192`, wss는 모두 TLS 1.3 `TLS_AES_128_GCM_SHA256`. 모든 실행이 성공했고, malformed와 시각 오류(`bad_stamp`, `no_stamp`)는 0이었다.

이 수치는 같은 컴퓨터 안에서 라이브러리끼리 비교하기 위한 것이다. 실제 네트워크나 다른 CPU에서는 크기와 순서가 달라질 수 있다. 범위가 겹치는 클라이언트끼리는 순위를 매기지 않았다.

- **수신 지연(busy-poll)**: rawws가 가장 짧고, 그다음 beast_tuned와 wspp(둘은 범위가 겹친다), beast, lws 순이다. ws와 wss 모두 같다. libhv는 busy-poll로 돌릴 수 없어 빠졌다.
- **수신 지연(sleep)**: 모든 클라이언트가 busy보다 30~45µs 길고 p99가 300~500µs다. 메시지 사이에 CPU가 깊은 절전 상태(C3)로 들어가기 때문으로 보인다([아래](#수신-지연-sleep)). 이 모드에서는 libhv와 rawws가 가장 짧고(범위가 겹친다), lws가 가장 길다.
- 지연을 커널 도착 시각으로 나누면, p50에서 `to_kernel`(서버, loopback, 커널 몫)은 클라이언트와 관계없이 ws 약 6µs, wss 약 10µs다. 클라이언트 사이의 차이는 거의 전부 `in_client`(커널 → 콜백)에서 난다.
- **최대 수신 처리량**: ws는 rawws(643만 msg/s), libhv와 beast_tuned(약 420만, 겹침), beast·beast_coro(약 56만), lws(39만), wspp(31만) 순이다. 느린 쪽은 클라이언트 CPU가 97~98%라 클라이언트가 병목이다.
- **echo 왕복 처리량**: uws가 가장 높고 libhv, wspp, beast와 beast_coro, lws 순이다. 서버와 클라이언트 모두 CPU가 100%에 이르지 않아, 어느 쪽의 한계인지는 알 수 없다.

### 수신 지연 (업비트 시세 재생)

`results/20261224-000647`: `RXSTAMP=1 REPLAY=recordings/upbit-20261220.rec POLL_MODES="sleep busy" REPEAT=3 DURATION=20`. 업비트 전체 934개 마켓(KRW, BTC, USDT)의 시세를 녹화된 시각대로 재생했다(메시지 중앙값 1.9 KB, 97%가 묶음으로 도착). 단위는 µs이고, p50은 3회 중앙값(괄호는 3회 최소~최대), p99는 3회 중앙값이다. `total`은 예정된 송신 시각 → 콜백, `to_kernel`은 예정된 송신 시각 → 커널 도착, `in_client`는 커널 도착 → 콜백이다. 분위수끼리는 더해지지 않는다([커널 도착 시각으로 지연 나누기](#커널-도착-시각으로-지연-나누기-rxstamp1)). busy와 sleep은 조건이 다르므로 두 표의 줄끼리 비교하지 않는다. 서버 송신이 늦은 tick은 0번, 500µs 이상 서버 멈춤은 실행마다 0~5번이었다.

#### busy-poll

| 클라이언트 | total p50 | total p99 | to_kernel p50 | to_kernel p99 | in_client p50 | in_client p99 |
|---|---:|---:|---:|---:|---:|---:|
| rawws | 12.6 (12.4–12.7) | 23.2 | 5.6 (5.5–5.7) | 14.4 | 6.7 (6.6–6.7) | 11.7 |
| beast_tuned | 15.3 (14.9–15.5) | 30.6 | 5.7 (5.6–5.8) | 16.7 | 9.1 (8.9–9.1) | 16.9 |
| wspp | 15.5 (15.4–15.7) | 32.0 | 5.7 (5.6–6.0) | 16.2 | 9.2 (9.2–9.3) | 19.0 |
| beast | 19.0 (18.8–19.9) | 50.9 | 5.7 (5.6–6.0) | 16.8 | 12.1 (12.0–13.3) | 41.2 |
| lws | 39.0 (38.9–40.0) | 124.6 | 5.6 (5.5–5.8) | 21.0 | 33.1 (33.0–33.7) | 112.1 |
| rawws wss | 19.6 (19.4–20.3) | 37.8 | 9.8 (9.8–10.0) | 23.6 | 9.5 (9.4–10.1) | 16.0 |
| wspp wss | 24.3 (22.2–24.6) | 46.1 | 10.4 (9.8–10.6) | 24.4 | 13.4 (12.2–13.7) | 24.6 |
| beast_tuned wss | 24.4 (23.5–25.7) | 49.2 | 10.2 (9.8–10.7) | 24.9 | 13.8 (13.5–14.7) | 27.0 |
| beast wss | 28.8 (28.4–29.7) | 66.0 | 9.7 (9.4–10.0) | 24.4 | 18.9 (18.9–19.5) | 44.4 |
| lws wss | 48.8 (47.1–52.9) | 154.6 | 9.9 (9.8–10.8) | 24.5 | 38.3 (37.4–42.3) | 136.7 |

- `to_kernel`은 p50(ws 5.6~5.7, wss 9.7~10.4)뿐 아니라 p99(ws 14~21, wss 24~25)도 클라이언트끼리 비슷하다. 이 환경에서 클라이언트를 아무리 줄여도 이 아래로는 내려가지 않는다.
- lws는 차이가 거의 전부 `in_client`다. lws는 수신 프레임을 바이트 단위 상태 기계로 처리하므로(perf에서 클라이언트 CPU의 64%가 `lws_ws_client_rx_sm`), 1.9 KB 메시지가 4~5개씩 묶여 오면 뒤의 메시지일수록 오래 기다린다. 클라이언트의 1 KB 수신 버퍼 설정을 32 KB로 고친 뒤 ws p50이 45.8µs(이전 격리 측정)에서 39.0µs로 줄었지만, 설정을 바꾸지 않은 beast(22.6 → 19.0)와 beast_tuned(18.7 → 15.3)도 비슷한 비율로 줄었고 비격리 확인에서도 차이가 없었으므로 이 수정의 효과로 볼 수 없다. 여전히 다른 클라이언트의 2배 이상이다.

#### sleep

| 클라이언트 | total p50 | total p99 | to_kernel p50 | to_kernel p99 | in_client p50 | in_client p99 |
|---|---:|---:|---:|---:|---:|---:|
| libhv | 45.5 (43.6–46.0) | 409.9 | 6.2 (6.1–6.9) | 39.6 | 40.5 (32.8–40.7) | 391.9 |
| rawws | 46.0 (46.0–47.0) | 308.5 | 6.0 (5.8–6.0) | 21.5 | 39.7 (39.7–39.9) | 302.3 |
| beast_tuned | 51.3 (51.3–52.1) | 384.5 | 5.9 (5.9–6.1) | 64.3 | 44.9 (44.8–45.2) | 354.8 |
| wspp | 51.8 (51.3–52.3) | 414.2 | 6.2 (6.0–6.2) | 57.4 | 44.6 (44.4–45.1) | 388.9 |
| beast | 52.5 (51.6–55.5) | 458.0 | 6.2 (5.8–6.9) | 44.3 | 44.0 (43.8–47.0) | 449.0 |
| lws | 80.5 (79.4–81.0) | 386.6 | 6.0 (5.9–6.2) | 69.9 | 73.8 (73.0–74.0) | 370.2 |
| rawws wss | 59.3 (58.6–59.6) | 484.6 | 10.5 (10.4–10.9) | 111.3 | 47.1 (46.8–47.1) | 458.5 |
| libhv wss | 60.5 (59.5–61.2) | 443.6 | 10.6 (10.4–11.1) | 47.8 | 50.6 (50.3–50.7) | 420.9 |
| wspp wss | 63.0 (61.7–63.6) | 431.6 | 10.5 (10.2–10.6) | 35.1 | 52.3 (51.9–52.7) | 414.5 |
| beast_tuned wss | 66.6 (65.9–67.7) | 488.4 | 11.1 (10.7–11.2) | 111.2 | 54.4 (54.0–54.8) | 447.5 |
| beast wss | 72.8 (72.4–76.0) | 407.6 | 10.4 (10.4–10.8) | 57.4 | 61.4 (61.1–64.2) | 373.5 |
| lws wss | 94.8 (93.2–95.0) | 394.0 | 10.3 (10.2–10.5) | 55.5 | 83.9 (83.3–84.6) | 374.5 |

- 모든 클라이언트가 busy보다 `in_client`가 30~45µs 길고, p99는 300~500µs다. 업비트 시세는 묶음이 평균 약 5.6 ms마다 오므로, 그 사이에 클라이언트 CPU가 쉰다. 비격리 확인에서 sleep 모드 rawws 재생(약 25초) 동안 클라이언트 CPU가 C3(빠져나오는 데 350µs로 표시된 가장 깊은 상태)에 4,180번, C2(18µs)에 2,070번 들어갔다. busy-poll에서는 C2와 C3를 합쳐 약 470번이었다(두 숫자 모두 서버가 녹화 파일을 읽는 동안을 포함한다). 그래서 깨어나는 시간이 원인일 가능성이 크지만, C3를 끄고 다시 재 보지는 않았다(`echo 1 | sudo tee /sys/devices/system/cpu/cpu4/cpuidle/state3/disable`).
- 예전 512 B, 초당 1만 개 측정에서 libhv sleep p50이 11µs대로 낮게 나왔던 것은 메시지 간격이 100µs로 짧아 깊이 잠들지 않았기 때문으로 추정한다. 다만 같은 조건의 다른 클라이언트(16~18µs)보다 낮았던 이유는 이것으로 설명되지 않고, 확인하지 않았다. 이번에는 libhv가 rawws와 범위가 겹칠 뿐, 유독 빠르지 않다.
- rawws wss는 sleep에서 p90이 289.8µs로, 다른 클라이언트(84~162µs)보다 훨씬 크다. busy에서는 그렇지 않다. 원인은 확인하지 않았다.

### 최대 수신 처리량

`results/20261224-003211`: `FLOOD=1 PAYLOAD=512 POLL_MODES=sleep REPEAT=3 DURATION=10`(BURST 기본값 128). 서버가 512 B 프레임 128개(약 66 KB)씩 최대 속도로 보낸다. msg/s와 CPU는 3회 중 msg/s가 중앙인 실행의 값이고, 범위는 3회 최소~최대다. CPU는 코어 하나를 100%로 본 사용률이다. 100%에 가까운 쪽이 병목이다.

| 클라이언트 | ws msg/s | ws 범위 | 클라/서버 CPU | wss msg/s | wss 범위 | 클라/서버 CPU |
|---|---:|---|---:|---:|---|---:|
| rawws | 6,434,175 | 6.34M–6.56M | 83% / 75% | 2,002,843 | 1.97M–2.01M | 74% / 78% |
| libhv | 4,242,935 | 3.99M–4.31M | 83% / 29% | 2,643,197 | 2.42M–2.71M | 90% / 72% |
| beast_tuned | 4,235,306 | 4.16M–4.32M | 86% / 34% | 1,948,799 | 1.81M–1.99M | 92% / 54% |
| beast | 566,546 | 0.57M–0.57M | 97% / 6% | 589,505 | 0.59M–0.59M | 97% / 20% |
| beast_coro | 556,106 | 0.55M–0.56M | 98% / 7% | 569,030 | 0.56M–0.57M | 97% / 19% |
| lws | 393,890 | 0.39M–0.40M | 98% / 5% | 358,929 | 0.35M–0.37M | 97% / 13% |
| wspp | 314,047 | 0.31M–0.32M | 98% / 4% | 1,188,641 | 1.15M–1.20M | 95% / 38% |

- beast, beast_coro, lws, wspp ws는 클라이언트 CPU가 97~98%여서 **클라이언트가 병목**이다.
- rawws, libhv, beast_tuned는 클라이언트도 서버도 100%에 이르지 않는다. 무엇이 한계인지는 확인하지 않았다.
- **wss에서 libhv(264만)가 rawws(200만)보다 빠르다.** rawws wss는 양쪽 CPU가 74%, 78%로 어느 쪽도 포화되지 않았다. 원인은 확인하지 않았다.
- **wspp ws가 wss보다 느린 것은 라이브러리 구현 때문이다.** `wspp.h`는 ws에서 한 번에 최대 256 KB를 읽고, 프레임 하나를 꺼낼 때마다 `std::vector::erase`로 남은 데이터를 앞으로 옮긴다. perf로 보면 ws에서 CPU의 93%가 `memmove`였다. wss에서는 `SSL_read`가 TLS 레코드 하나(약 4 KB)만 돌려주므로 옮길 양이 적다. 실험으로 읽기 위치만 옮기게 바꾸면 비격리 측정에서 ws가 29만에서 83만으로 늘었다(이 수정은 커밋하지 않았다. 벤치는 라이브러리를 있는 그대로 잰다).
- beast와 beast_coro는 ws와 wss가 거의 같다(wss가 2~4% 높다). ws는 1,536 B씩 읽어 메시지당 0.34번 읽고, wss는 17 KB씩 읽어 0.03번이다. 읽기 횟수가 줄어든 만큼 복호화 비용을 메우는 것으로 보인다.
- **이전 측정(BURST 16)의 문제:** 서버가 8 KB씩 쓰면 실행마다 TCP 세그먼트가 따로 가거나(약 8.3 KB) 합쳐져(약 56 KB) 결과가 2배 차이 나는 두 모드로 갈렸다. loopback에서는 받는 쪽 커널 처리도 서버 CPU로 잡히므로, 세그먼트가 작으면 메시지당 서버 비용이 약 2.3배 컸다. 128개씩 쓰도록 바꾼 뒤로는 3회 범위가 모두 15% 안에 들어온다. 어느 모드로 시작하는지는 확인하지 못했다.
- **lws 설정 수정:** 이 벤치의 lws 클라이언트가 `rx_buffer_size = 1024`여서 소켓을 1 KB씩 읽었다. 0(=`pt_serv_buf_size` 32 KB)으로 고친 뒤 ws가 30만에서 39만이 됐고, ws가 wss보다 느리던 것도 없어졌다.
- 이 모드에서 서버는 소켓 버퍼가 차면 send에서 기다리므로, 서버 멈춤 수는 의미가 없다. 지연(p50 수 ms)도 대기열 시간이므로 보지 않는다.

### echo 왕복 처리량

`results/echo-20261224-004044`: `scripts/run_echo.sh`, `CONNECTIONS="2 500" PAYLOAD="512 1024" REPEAT=2 DURATION=12`. 서버는 uWebSockets `ws_echo_server`이고, 클라이언트가 보낸 메시지가 되돌아온 횟수를 센다. 대역폭이 아니라 **왕복** 처리량이다. 단위는 Msg/sec, 2회 실행 값이다.

| 클라이언트 | 2 연결, 512 B | 2 연결, 1024 B | 500 연결, 512 B | 500 연결, 1024 B |
|---|---:|---:|---:|---:|
| uws (`load_test_websocket`) | 122,066 / 120,769 | 119,147 / 118,030 | 131,431 / 126,368 | 123,352 / 123,733 |
| libhv | 113,280 / 110,460 | 108,918 / 106,924 | 110,276 / 115,484 | 100,297 / 96,804 |
| wspp | 103,956 / 103,570 | 97,845 / 98,016 | 100,000 / 101,500 | 92,250 / 78,250 |
| beast | 87,554 / 85,786 | 83,582 / 83,204 | 90,250 / 85,500 | 81,122 / 75,122 |
| beast_coro | 84,169 / 84,196 | 83,380 / 83,896 | 80,250 / 84,878 | 80,000 / 72,128 |
| lws | 69,610 / 69,882 | 58,570 / 57,717 | 74,725 / 75,268 | 57,750 / 53,500 |

- 서버 CPU는 39~64%, 클라이언트 CPU는 62~83%였다. 어느 쪽도 코어 하나를 다 쓰지 않으므로, 이 숫자를 서버나 클라이언트의 최대 성능으로 볼 수 없다.
- beast와 beast_coro는 값이 겹치는 칸이 많아 둘의 순서는 정할 수 없다. 500 연결, 1024 B에서는 wspp(92,250 / 78,250)와 beast, beast_coro의 두 실행 차이가 10~15%로 다른 칸보다 크다.
- lws만 512 B에서 1024 B로 가면 17~26% 줄어든다. 바이트 단위 수신 처리와 맞는다. 1 KB 수신 버퍼 설정을 고친 뒤에도 echo 값은 이전 측정과 비슷하다. 500 연결이 2 연결보다 조금 높은 이유는 확인하지 않았다.
- rawws와 beast_tuned는 push 모드만 지원해서 빠졌다.

### 결과 분석

- `uwebsocket(max)`(v20.71.0): 실제 웹소켓 클라이언트 구현체는 아니다. tcp socket을 이용해 웹소켓 프로토콜을 시뮬레이션한다. 해당 시스템에서 나올 수 있는 웹소켓 클라이언트의 최대 성능을 측정하기 위한 기준이 된다.
- [wspp](https://github.com/pinwhell/wspp)(v0.1.0): 라이브러리가 event loop를 제공하진 않기 때문에, N개의 연결을 시뮬레이션하기 위해 busy polling 방식으로 구현했다. gzip compress 기능이 없다.
- `boost/beast`(v1.90.0): C++ 애증의 프로젝트 Boost에 포함된 구현체. 컴파일 속도가 너무 느리고, 사용이 편하진 않다.
- `libwebsocket`(v4.3.5): 중국산 C구현체. system event loop를 사용했다.
- [`CAF`](https://github.com/actor-framework/actor-framework): C++ actor 구현체. 웹소켓 구현체가 experimental로 제공된다.
- [`PhotonLibOS`](https://github.com/alibaba/PhotonLibOS): v0.9.4 (on-dev) 에서 간단한 웹소켓 구현체가 추가되었다.


## TODO

- 더 엄밀한 성능 측정 방법 고려
- 다른 라이브러리 추가:
  - https://github.com/actor-framework/actor-framework (experimental)
  - https://github.com/alibaba/PhotonLibOS (0.9.4 에서 포함될 예정)
  - https://github.com/ithewei/libhv
  - https://github.com/tatsuhiro-t/wslay + I/O lib
  - https://github.com/Qihoo360/evpp + websocket lib
  - https://github.com/cesanta/mongoose


## 수신 지연 측정 (push 모드)

echo 처리량은 트레이딩 클라이언트에 중요한 "거래소가 보낸 메시지를 받아 콜백이 불리기까지 걸리는 시간"의 분포를 보여주지 않는다. push 모드는 이것을 잰다.

- `push_server`가 정해진 시각표(`--rate`, `--burst`)대로 TEXT 프레임을 보낸다. payload 앞 20바이트에 **보내기로 예정된 시각**(CLOCK_MONOTONIC ns)을 적는다. 서버나 클라이언트가 밀려도 예정 시각 기준이라 지연이 숨지 않는다(coordinated omission 방지).
- 클라이언트는 `--mode push`로 실행하면 요청을 보내지 않고, 메시지 콜백에서 `현재 시각 - 예정 시각`을 HdrHistogram에 기록한다(`common/latency.h`).
- `--interval`초마다 구간 p50/p90/p99/p99.9/p99.99/max를, `--warmup` 이후 `--duration`초가 지나면 전체 요약을 출력하고 종료한다. `--hgrm`을 주면 전체 히스토그램을 파일로 남긴다(µs 단위).
- 서버는 프레임을 미리 만들어 두고 타임스탬프만 바꿔 `send()`하므로 거의 일을 하지 않는다. 틱 사이에는 busy-wait하므로 전용 코어에 고정한다.
- `uwebsockets/load_test_websocket`은 클라이언트 라이브러리가 아니라서 push 모드가 없다.

직접 실행:
```
$ taskset -c 2 ./build/push_server/push_server --connections 1 --rate 10000 --payload 512
$ taskset -c 4 ./build/boost_beast/beast_client --mode push --port 9002 --connections 1 --payload 512 --warmup 2 --duration 30
```

스크립트로 전체 실행(클라이언트별 반복, 환경 정보와 결과를 `results/<시각>/`에 저장):
```
$ ./scripts/run_push.sh
$ RATE=50000 PAYLOAD=1024 REPEAT=5 CLIENTS="beast lws" ./scripts/run_push.sh
$ PERF=1 ./scripts/run_push.sh   # perf stat도 함께 기록
```

결과 폴더를 Markdown 표로 정리(반복 실행의 중앙값, 최악 max, late ticks, 실패 수):
```
$ python3 scripts/summarize.py results/<시각>          # 클라이언트 × 모드 요약
$ python3 scripts/summarize.py results/<시각> --runs   # 실행별 행도 함께
```

`SERVER_CPU`(기본 2)와 `CLIENT_CPU`(기본 4)는 서로 다른 물리 코어여야 한다. Ryzen 5 5560U에서는 SMT 쌍이 (0,1) (2,3) … (10,11)이다(`lscpu -e`로 확인).

### 거래소 시세 녹화·재생

일정한 간격의 같은 크기 메시지 대신, 실제 시세를 녹화해 크기와 몰림을 그대로 재생한다.

```
# 업비트 전체 마켓의 호가(30단계)·체결·현재가를 5분 녹화 (공개 시세, API 키 불필요)
$ ./build/recorder/upbit_recorder --out recordings/upbit.rec --seconds 300
# 메시지 종류, 크기, 초당 건수, 몰림 확인
$ python3 scripts/recording_info.py recordings/upbit.rec
# 재생하며 측정 (끝까지 가면 처음부터 반복)
$ REPLAY=recordings/upbit.rec ./scripts/run_push.sh
$ REPLAY=recordings/upbit.rec SPEED=10 ./scripts/run_push.sh   # 10배속
```

- 녹화 파일에는 메시지마다 **그 메시지를 완성한 소켓 읽기가 끝난 시각**을 적는다(`common/recording.h`). 한 번의 읽기로 같이 온 메시지는 시각이 같고, 재생할 때도 한 번의 쓰기(wss면 한 TLS 레코드, 16KB가 넘으면 여러 개)로 함께 보낸다.
- 재생되는 메시지는 앞에 예정 송신 시각 20바이트가 붙어 원본보다 20바이트 크다. 지연 계산 방식은 고정 크기 메시지와 같다. 같이 온 묶음에서는 뒤쪽 메시지일수록 앞 메시지의 처리를 기다리므로 지연이 길다.
- 모든 실행이 녹화의 앞부분부터 `WARMUP + DURATION`초를 똑같이 쓴다. 전체를 쓰려면 `DURATION`을 녹화 길이에 맞춘다.
- `RATE`, `PAYLOAD`, `BURST`는 쓰지 않는다. `late ticks`는 예정보다 100µs 넘게 늦은 쓰기 횟수다.
- 시세 데이터라 녹화 파일은 커밋하지 않는다(`/recordings/`는 gitignore).

### beast_exec, beast_tuned (Beast 수신 경로 개선)

업비트 시세를 재생하면 Beast가 wspp보다 느리다. wss에서 메시지 한 건에 쓰는 사용자 영역 명령어가 wspp의 약 1.8배인데, 한 곳이 아니라 Asio의 비동기 처리에 퍼져 있다. 같은 소스(`boost_beast/beast_tuned_client.cpp`)로 두 가지를 만들어 효과를 나눠 본다. `beast_client`는 Beast 예제 방식 그대로 둔다.

| 클라이언트 | 바꾼 것 |
| --- | --- |
| `beast_exec` | `beast::tcp_stream`(실행기가 `any_io_executor`) 대신 `net::basic_stream_socket<tcp, net::io_context::executor_type>`을 쓴다. 타입만 바꾸면 된다 |
| `beast_tuned` | 위 변경에 더해 WebSocket과 소켓(wss면 TLS) 사이에 `read_ahead_stream`을 넣는다 |

`read_ahead_stream`은 도착한 데이터를 한 번에 읽고 프레임 경계를 안다. 거래소는 메시지를 여러 개씩 묶어 보내는데, 첫 메시지만 `async_read()`로 받고 이미 다 도착한 나머지는 `ws.read()`로 메모리에서 바로 꺼낸다. 압축(permessage-deflate)을 쓰는 연결에는 맞지 않는다.

```
$ REPLAY=recordings/upbit.rec CLIENTS="beast beast_exec beast_tuned wspp" TRANSPORTS="ws wss" POLL_MODES=busy ./scripts/run_push.sh
```

`beast::tcp_stream`을 쓰지 않으므로 소켓 단위 타임아웃(`expires_after`)은 없다. WebSocket 핸드셰이크 타임아웃은 `websocket::stream_base::timeout`으로 그대로 걸린다. 기본 `CLIENTS`에는 들어 있지 않다.

### rawws (직접 만든 클라이언트)

`rawws/rawws_client.cpp`는 WebSocket·이벤트 루프 라이브러리 없이 non-blocking 소켓, OpenSSL, 최소한의 프레임 파서만으로 만든 클라이언트다. 라이브러리를 걷어냈을 때 얼마나 남는지 보는 기준선이다.

- 수신 버퍼 하나를 재사용하며 프레임을 제자리에서 파싱하고, 복사·할당 없이 view로 넘긴다
- 읽을 수 있는 소켓은 EAGAIN까지 모두 읽은 뒤에 다시 기다린다
- `--busy-poll`이면 non-blocking 읽기를 반복하고, 아니면 `epoll_wait`에서 잔다(TLS에 남은 레코드가 있으면 잠들지 않는다)
- `TCP_NODELAY`를 켜고, `--tcp-ack`는 다른 클라이언트와 똑같이 적용한다
- push 모드만 지원한다. TEXT/BINARY(조각 포함), ping→pong, close만 처리하고 permessage-deflate는 없다

### 서버 멈춤 추적

서버가 밀리면 그 사이 모든 메시지가 늦게 찍혀 p99.99와 max가 서버 탓으로 부풀려진다. 서버는 종료할 때 `late ticks`(한 주기 이상 늦게 시작한 틱 수)와 함께, 송신 루프가 `--stall-us`(기본 500µs) 이상 멈춘 구간을 출력한다:
```
push_server: stall at 01:23:45.678901 (t=+14.212s) 2870 us during wait, cpu 2, ctx switches invol 0 vol 0, faults minor 0 major 0
```
- `during`: 멈춘 동안 하던 일 (`wait` 틱 대기, `send` 전송, `service` 클라이언트 프레임 읽기)
- `ctx switches invol`: 다른 작업에 CPU를 뺏긴 횟수. 0인데 멈췄다면 인터럽트, SMI, CPU 클럭·절전 상태 쪽을 의심한다.
- 시각은 벽시계라 `journalctl -k`나 `dmesg -T`와 맞춰 볼 수 있다.

**알려진 원인: nf_conntrack 정리 작업.** Fedora(커널 7.3, 연결 추적 테이블 262,144칸)에서는 61.44초마다 커널 작업(kworker)이 이 테이블 전체를 훑으며 그 CPU를 약 3ms 차지했다. cgroup 격리로는 막을 수 없어 30초 실행의 절반쯤에서 서버나 클라이언트가 약 2.9ms 밀렸다. 측정 전에 테이블을 줄이면 사라진다(재부팅하면 기본값으로 돌아온다):
```
$ sudo sysctl net.netfilter.nf_conntrack_buckets=8192
```

`run_push.sh`는 실행마다 `/proc/interrupts`와 `/proc/softirqs`를 `<tag>.irq.before/after`로 남긴다. 둘을 비교하면 그 실행 동안 서버 CPU에 어떤 인터럽트가 몇 번 왔는지 알 수 있다.

### busy-poll

`--busy-poll`을 주면 이벤트 루프가 epoll/poll에서 잠들지 않고 non-blocking으로 계속 돈다. 코어 하나를 100% 쓰는 대신, 잠들었다 깨어나는 비용과 그 사이 다른 작업에 밀리는 일이 사라진다. `run_push.sh`는 기본으로 두 모드(`POLL_MODES="sleep busy"`)를 모두 돈다.

| 클라이언트 | 기본(sleep) | `--busy-poll` |
| --- | --- | --- |
| beast, beast_coro | `io_context::run()` | `io_context::poll()` 반복 |
| lws | `lws_service(ctx, 0)` (이벤트까지 대기) | `lws_service(ctx, -1)` (대기 없음) |
| wspp | 모든 소켓에 `poll(2)`로 대기 후 처리 | `client.poll()` 반복 |
| libhv | `EventLoop::run()` | 지원 안 함 (대기 시간을 바꿀 수 없음) |

이전 버전의 wspp는 항상 busy-poll이었다. 지금은 기본이 다른 클라이언트와 같은 sleep 모드다.

### wss (TLS)

실제 거래소는 wss로 접속하므로 TLS 복호화 비용과 라이브러리의 TLS 처리 방식도 지연에 들어간다. `push_server --secure`는 시작할 때 자체 서명 인증서(P-256, CN=localhost, 1일)를 만들어 wss로 받고, 협상된 TLS 버전과 cipher를 로그에 남긴다. 클라이언트에도 `--secure`를 주면 wss로 접속한다. 벤치용이라 클라이언트는 인증서를 검증하지 않는다.

```
$ taskset -c 2 ./build/push_server/push_server --secure --connections 1
$ taskset -c 4 ./build/boost_beast/beast_client --mode push --secure --connections 1
$ TRANSPORTS="ws wss" ./scripts/run_push.sh   # ws와 wss를 같이 돌린다
```

wss 실행은 `<클라이언트>-wss-<모드>-r<n>`으로 저장되어 `summarize.py` 표에 `beast-wss`처럼 별도 행으로 나온다. libhv는 CPM으로 받을 때 `WITH_OPENSSL`을 켜서 빌드한다(이 옵션을 바꾼 뒤에는 build 폴더를 새로 만드는 것이 안전하다).

### BoringSSL 비교

`-DWITH_BORINGSSL=ON`으로 configure하면 같은 소스를 BoringSSL로도 빌드한다. 약 330MB를 내려받으므로 기본은 꺼져 있다. `push_server`는 항상 OpenSSL을 쓴다.

```
$ cmake -S . -B build -DWITH_BORINGSSL=ON && cmake --build build
$ CIPHER=TLS_AES_128_GCM_SHA256 CLIENTS="rawws rawws_boring beast_tuned beast_tuned_boring" TRANSPORTS=wss POLL_MODES=busy ./scripts/run_push.sh
```

- 추가되는 클라이언트: `rawws_boring`, `beast_boring`, `beast_tuned_boring`. wspp는 BoringSSL에 없는 `BIO_new_ssl_connect()`를 써서 빌드되지 않는다.
- **`CIPHER`로 암호를 맞춰야 한다.** 그대로 두면 OpenSSL은 AES-256, BoringSSL은 AES-128을 협상해서 다른 조건을 비교하게 된다. 업비트는 `TLS_AES_128_GCM_SHA256`을 쓴다(2026-12 확인). 협상된 암호는 서버 로그의 `TLS` 줄에 남는다.
- 빌드 조건: OpenSSL 3.6.2(Conan)와 BoringSSL 0.20261208.0 모두 gcc `-O3`, 어셈블리 사용, LTO 없음.
- BoringSSL에는 read-ahead가 없어 `rawws_boring`은 TLS 레코드마다 소켓을 두 번 읽는다(헤더, 본문). Asio는 자체 버퍼로 읽으므로 Beast는 차이가 없다.

### ACK 방식 (`--tcp-ack`)

클라이언트 커널이 받은 데이터에 언제 ACK를 보내는지도 수신 지연에 영향을 준다. 이 시점은 메시지 크기와 라이브러리가 소켓을 읽는 방식에 따라 달라져서, 그대로 두면 라이브러리 비교에 섞인다. 예를 들어 512B ws에서 Beast는 메시지마다 ACK를 보내지만, wss에서는 2개마다 보내서 TLS를 쓰는 wss가 오히려 빠르게 나온다. `--tcp-ack`는 모든 클라이언트의 ACK 방식을 맞춘다.

| `--tcp-ack` | 동작 |
| --- | --- |
| `default` | 커널에 맡긴다 |
| `quick` | 메시지마다 `TCP_QUICKACK=1`을 설정해 바로 ACK를 보낸다 |
| `delayed` | 메시지마다 `TCP_QUICKACK=0`을 설정해 ACK를 미룬다 |

```
$ taskset -c 4 ./build/boost_beast/beast_client --mode push --connections 1 --tcp-ack delayed
$ ACK_MODES="quick delayed" TRANSPORTS="ws wss" POLL_MODES=busy ./scripts/run_push.sh
```

지연을 기록한 뒤에 설정하므로 설정 비용은 그 메시지의 지연에 들어가지 않는다. 설정이 실제로 먹혔는지는 로그의 `acks_per_seg`와 `summarize.py`의 `ACKs/seg` 열(받은 데이터 세그먼트당 보낸 ACK 수)로 확인한다. push 모드에만 적용된다.

loopback에서는 ACK 처리도 같은 컴퓨터의 CPU를 쓰므로, 여기서 본 차이가 실제 네트워크에서도 그대로 나온다고 볼 수는 없다.

### 커널 도착 시각으로 지연 나누기 (`RXSTAMP=1`)

`total`(예정된 송신 시각 → 콜백)만으로는 그중 얼마가 서버·커널·네트워크 몫이고 얼마가 클라이언트 몫인지 알 수 없다. `build/rxstamp/librxstamp.so`를 `LD_PRELOAD`로 넣으면 데이터가 커널에 도착한 시각(`SO_TIMESTAMPING` 소프트웨어 수신 시각)을 기록해, 지연을 두 구간으로 나눠 보여 준다.

- `to_kernel`: 예정된 송신 시각 → 커널이 데이터를 받은 시각. 서버, loopback, 커널 수신 처리 몫이다. 클라이언트를 아무리 줄여도 이 아래로는 내려가지 않으므로, 이것이 이 환경에서의 **하한**이다.
- `in_client`: 커널 수신 → 콜백. 깨어나기(epoll), 소켓 읽기, TLS 복호화, WebSocket 파싱이 모두 여기 들어간다. 라이브러리끼리 비교할 구간이다.

```
$ RXSTAMP=1 TRANSPORTS="ws wss" POLL_MODES=busy ./scripts/run_push.sh
```

라이브러리 코드는 고치지 않는다. 라이브러리가 부르는 `read`, `recv`, `recvfrom`, `readv`, `recvmsg`(`__read_chk` 등 포함)를 가로채 `recvmsg`로 바꿔 부르고, 반환값, errno, 데이터와 플래그는 그대로 돌려준다. 클라이언트 7종 모두 ws와 wss에서 시각이 잡히는 것을 확인했다. 비격리 측정에서 shim 유무에 따른 p50 차이는 ±0.7µs 이내로, 잡음과 구분되지 않았다.

주의할 점:
- 세 숫자의 분위수는 서로 더해지지 않는다. 메시지 하나에서는 `to_kernel + in_client = total`이지만, `to_kernel`의 p50과 `in_client`의 p50을 더해도 `total`의 p50이 아니다. 각각 따로 정렬한 분포이기 때문이다.
- TCP는 읽기 한 번에 대해 마지막으로 읽은 세그먼트의 도착 시각만 알려 준다. 그래서 메시지에는 콜백 직전에 그 연결에서 마지막으로 성공한 읽기의 시각을 붙인다. 한 번에 여러 메시지를 읽었거나 미리 읽어 둔 버퍼에서 메시지를 꺼내면, 그 시각은 메시지의 실제 도착보다 늦을 수 있다. 즉 `to_kernel`은 상한, `in_client`는 하한이다.
- wss에서는 TLS 레코드 단위로 읽으므로 복호화 시간이 `in_client`에 들어간다.
- 커널 시각은 `CLOCK_REALTIME`이라 `CLOCK_MONOTONIC`으로 바꿔서 쓴다. 차이는 256개 시각마다 다시 잰다. NTP가 시계를 건너뛰게 하면 그 사이 메시지가 틀릴 수 있다. 송신보다 이르거나 콜백보다 늦은 시각은 `bad_stamp`으로 세고 기록하지 않는다.
- libc를 거치지 않는 라이브러리(직접 syscall, io_uring, 정적 libc)는 시각을 얻지 못한다. 이때는 0으로 기록하지 않고 `split unavailable`로 표시한다.

### 최대 수신 처리량 (`FLOOD=1`)

`push_server --flood`는 일정 간격 없이 연결이 받아 주는 만큼 빠르게 보낸다. 한 번 쓸 때 `BURST`개 프레임을 묶고, 각 프레임에는 실제 송신 시각을 넣는다(지연은 대부분 대기 시간이 된다). 클라이언트는 `throughput msg/s=… MiB/s=… cpu=…%`를 출력하고, 서버는 끝날 때 자기 CPU 사용률을 출력한다. CPU 사용률은 코어 하나를 100%로 본다. 100%에 가까운 쪽이 병목이다. 둘 다 낮으면 어디가 한계인지 이 숫자만으로는 알 수 없다. 서버가 한 번에 쓰는 양이 작으면 TCP 세그먼트 크기가 실행마다 달라져 결과가 두 갈래로 나뉘므로, 기본으로 128개(약 66 KB)씩 쓴다.

```
$ FLOOD=1 POLL_MODES=sleep TRANSPORTS="ws wss" ./scripts/run_push.sh   # BURST 기본 128
```

### echo 처리량 (`scripts/run_echo.sh`)

TL;DR 표의 원래 측정이다. `ws_echo_server`(uWebSockets)에 연결을 여러 개 열고 echo 응답 수를 센다. 연결 수와 payload를 바꿔 가며 돌리고, 클라이언트와 서버의 CPU 사용률도 함께 기록한다.

```
$ CONNECTIONS="2 500" PAYLOAD="512 1024" REPEAT=3 ./scripts/run_echo.sh
```

`results/echo-<시각>/summary.md`에 실행별 Msg/sec(첫 2초 구간을 뺀 중앙값)가 나온다. rawws와 beast_tuned는 push 모드만 지원하므로 빠진다. 비격리 측정에서는 500 연결에서도 서버가 코어 하나를 다 쓰지 않았다(40~64%). 즉 이 숫자가 서버 한계는 아니고, 왕복을 기다리는 시간이 섞인다. 수신 처리량만 보려면 `FLOOD=1`이 더 직접적이다.

### 코어 격리

다른 프로세스가 측정 코어에 올라오면 꼬리 지연이 튄다. 재부팅 없이 systemd cgroup으로 일반 작업을 다른 코어로 몰아낼 수 있다(재부팅하면 원래대로 돌아온다):
```
# 서버 2,3 / 클라이언트 4,5 물리 코어를 비우기
$ sudo systemctl set-property --runtime user.slice AllowedCPUs=0-1,6-11
$ sudo systemctl set-property --runtime system.slice AllowedCPUs=0-1,6-11
$ sudo systemctl set-property --runtime init.scope AllowedCPUs=0-1,6-11
# 벤치는 제한하지 않은 별도 slice에서 실행 (system.slice 아래면 위 제한에 같이 걸린다)
$ sudo systemd-run --scope --slice=bench.slice -p AllowedCPUs=0-11 --uid=$USER ./scripts/run_push.sh
# 되돌리기
$ sudo systemctl set-property --runtime user.slice AllowedCPUs=
$ sudo systemctl set-property --runtime system.slice AllowedCPUs=
$ sudo systemctl set-property --runtime init.scope AllowedCPUs=
```

커널 스레드와 타이머 틱까지 막으려면 부팅 옵션을 쓴다(재부팅 필요):
```
$ sudo grubby --update-kernel=ALL --args="isolcpus=2-5 nohz_full=2-5 rcu_nocbs=2-5"
$ sudo grubby --update-kernel=ALL --remove-args="isolcpus nohz_full rcu_nocbs"   # 되돌리기
```

loopback은 NIC 인터럽트가 없어서 패킷 처리(softirq)가 대부분 보내는 쪽 CPU에서 돈다. 그래서 서버 코어도 함께 비워야 한다.

## 측정 오차 줄이기

https://it-jinsu.tistory.com/3

```
$ sudo dnf install -y stress
```

CPU boost 일시적으로 끄기
```
$ echo "0" | sudo tee /sys/devices/system/cpu/cpufreq/boost
```

[RPS](https://docs.redhat.com/en/documentation/red_hat_enterprise_linux/6/html/performance_tuning_guide/network-rps)를 써서 loopback 패킷 처리 CPU 피닝: (효과는 없는 듯?)
```
$ echo "1" | sudo tee /sys/class/net/lo/queues/rx-0/rps_cpus
```

적용되어 있는지 확인:
```
$ stess -c 12

다른 탭에서 clock이 고정되어 있는 지 확인
$ watch -n1 "grep MHz /proc/cpuinfo"
```

설정 되돌리기
```
$ echo "1" | sudo tee /sys/devices/system/cpu/cpufreq/boost
$ echo "000" | sudo tee /sys/class/net/lo/queues/rx-0/rps_cpus
```

## Memo

Run server:
```
$ taskset -c 1 ./build/uwebsockets/ws_echo_server
```

Run client:
```
$ taskset -c 3 ./build/uwebsockets/load_test_websocket 500 127.0.0.1 9001 0 0 1024
$ taskset -c 3 ./build/wspp/wspp_client --connections 500 --payload 1024
$ taskset -c 3 ./build/boost_beast/beast_client --connections 500 --payload 1024
$ taskset -c 3 ./build/boost_beast/beast_coro_client --connections 500 --payload 1024
$ taskset -c 3 ./build/libwebsockets/lws_client --connections 500 --payload 1024
$ taskset -c 3 ./build/libhv/hv_client --connections 500 --payload 1024

$ taskset -c 3 ./build/uwebsockets/load_test_websocket 2 127.0.0.1 9001 0 0 512
$ taskset -c 3 ./build/wspp/wspp_client --connections 2 --payload 512
$ taskset -c 3 ./build/boost_beast/beast_client --connections 2 --payload 512
$ taskset -c 3 ./build/boost_beast/beast_coro_client --connections 2 --payload 512
$ taskset -c 3 ./build/libwebsockets/lws_client --connections 2 --payload 512
$ taskset -c 3 ./build/libhv/hv_client --connections 2 --payload 512
```


## Reference

- https://github.com/fffaraz/awesome-cpp
- https://github.com/facundofarias/awesome-websockets
