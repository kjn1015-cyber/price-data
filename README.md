# price-data

국장·미장 일봉을 GitHub Actions가 매일 받아 `data` 브랜치에 쌓아 두는 저장소입니다.
Claude 스킬(시황판·시장 온도판·주말 리뷰 등)은 야후를 직접 부르는 대신 여기서 읽습니다.

## 언제 도나

| 시각(KST) | 무엇 | 비고 |
|---|---|---|
| 월~금 16:30 | 국장 야후 일봉 + KRX 공식(키 있을 때) | 야후 종가가 15:30 이후 값인지 확인한 뒤 받음 |
| 화~토 06:15 | 미장 야후 일봉 | 전날 미국 종가 |
| 월~금 09:00 | KRX 공식 일별 데이터 | 키 없으면 건너뜀. 최근 10일 중 빠진 날만 채움 |

GitHub 예약 실행은 몇십 분 늦게 시작할 때가 있습니다. 손으로 돌리려면 Actions → daily-prices → Run workflow.

## data 브랜치 구성

```
kr/bars.parquet     sym, date, open, high, low, close, adjclose, volume (3년)
kr/universe.csv     코스피·코스닥 시총 2,000억↑(보통주·우선주) + 섹터 ETF 30개·지수·환율
kr/meta.json        asof(기준일), 받은 시각, 실패·빈 종목
us/...              S&P 500 + 지수·원자재·시장/섹터/테마 ETF (universe/us_extra.txt)
krx/YYYY/YYYYMMDD.csv   KRX 공식 일별매매정보(코스피·코스닥·ETF 전 종목) — 날짜별로 계속 쌓임
krx/meta.json
```

- 야후 일봉은 매번 3년치를 새로 받아 통째로 바꿉니다. `close`는 분할 반영, `adjclose`는 분할+배당 반영 값입니다.
- 이번 실행에서 못 받은 종목은 직전 실행 값을 그대로 두고 `meta.json`의 `stale_kept_from_previous_run`에 적습니다.
- `data` 브랜치는 이력 없이 최신 커밋 하나만 남깁니다(저장소가 커지지 않게). KRX 파일은 매번 다음 커밋으로 옮겨 가므로 계속 남습니다.

## 수급 데이터 (flows)

누가 사고파는지를 보는 데이터입니다. 수급 대시보드가 여기서 읽습니다.

| 시각(KST) | 무엇 | 비고 |
|---|---|---|
| 월~금 20:40 | 국장: KRX 투자자별 순매수 | 빠진 날을 채우고 최근 3일은 매번 다시 받음(저녁에 숫자가 고쳐지므로) |
| 화~토 11:30 | 미장: 지수선물 포지션·공매도 잔고·ETF 좌수 | 토요일 실행에서 그 주 COT가 잡힘 |

손으로 돌리려면 Actions → daily-prices → Run workflow → `flowkr` / `flowus` / `flows`.

```
flows/kr/panel.parquet            종목×일자: 시가·고가·저가·종가, 거래대금, 시총, 주체별 순매수(원). 최근 280거래일, 시총 1,000억↑
                                  net_fore 외국인 · net_pens 연기금 등 · net_trust 투신 · net_pef 사모 · net_fin 금융투자 · net_inst 기관합계 · net_indi 개인
flows/kr/market.parquet           시장 전체 주체별 순매수(일별, 코스피·코스닥)
flows/kr/index.parquet            코스피·코스닥 지수 종가
flows/kr/industry.csv             KRX 업종 분류
flows/kr/sector_etf.csv           universe/kr_extra.txt의 섹터 ETF 구성 종목과 비중
flows/us/cot.parquet              CFTC Traders in Financial Futures: S&P 500·나스닥100·러셀2000·다우·VIX 선물 (주간, 5년)
flows/us/short_interest.parquet   FINRA 공매도 잔고: S&P 500 + us_extra.txt 종목 (최근 14회)
flows/us/shares.csv               발행주식 수·시총 (야후)
flows/us/etf_shares.parquet       SPDR ETF 26개의 NAV·좌수·순자산, 자금 유출입 = 좌수 변화 × NAV (2년)
flows/dash/*.csv                  대시보드가 읽는 작은 표 (scripts/flows_dashboard.py가 만듦)
```

- 국장 숫자는 KRX 정보데이터시스템(data.krx.co.kr)의 통계 화면 조회입니다(2026-12-25부터 로그인 없이 열림). 공식 Open API가 아니므로 천천히 받습니다(동시에 3건).
- 12년치 과거 패널이 필요하면 `python scripts/collect_flows.py backfill 폴더 2014 2026` (연도마다 5~6분).
- 이 저장소가 공개 상태이면 data 브랜치의 KRX 원자료도 누구나 받을 수 있습니다. 재배포가 마음에 걸리면 저장소를 비공개로 바꾸세요. 비공개여도 Claude 세션은 저장소를 연결해 읽을 수 있습니다.

## 종목 더하기

`universe/kr_extra.txt`, `universe/us_extra.txt`에 한 줄씩 추가합니다(야후 표기, 예: `005930.KS`, `BRK-B`, `^VIX`).
S&P 500 구성과 국장 시총 기준 종목은 매 실행 때 자동으로 갱신됩니다.

## KRX 공식 데이터 켜기

1. openapi.krx.co.kr 가입 → 인증키 신청
2. 서비스 이용 신청: 유가증권 일별매매정보, 코스닥 일별매매정보, ETF 일별매매정보
3. 이 저장소 Settings → Secrets and variables → Actions → New repository secret
   이름 `KRX_API_KEY`, 값에 인증키
4. Actions에서 krx로 한 번 돌려 `krx/meta.json`의 `saved`·`notes` 확인 (HTTP 401/403이면 서비스 승인 전)

## 읽는 법 (Claude 세션)

```bash
git clone -q --depth 1 --branch data https://github.com/kjn1015-cyber/price-data /home/claude/price-data-data
```
```python
import sys; sys.path.insert(0, '/home/claude/price-data/scripts')
from load import load
bars, meta = load('kr', '/home/claude/price-data-data')
```
