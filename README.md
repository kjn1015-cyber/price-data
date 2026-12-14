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
