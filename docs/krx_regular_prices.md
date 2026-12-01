# KRX 정규장 확정 일봉

Quant는 KRX 정규장 확정 OHLC와 원주가를 사용한다. KIS 투자자 동향 요청 `FHPTJ04160001`의 `J`와 `stck_clpr`는 종가의 정규장 확정 근거가 될 수 없다. 기존 수정주가 입력 `0` 대신 공급자 예제에서 안내하는 공란으로 수급을 요청하고, 수급 수량을 사용하는 기존 산식은 승인된 KRX 종가를 곱한다. KIS 기간별 시세 `FHKST03010100`의 원주가 플래그 `1`은 별도 계약이다. [KRX 일별 시세][1] · [KIS 투자자 동향 예제][2] · [KIS 기간별 시세 예제][3]

기존 `scraper.py`의 기본 실행은 KIS 수집을 사용한다. `data.csv`와 `score_trend.csv`에 잠정 상태·기준일·전체 종목 수를 기록하고 `history_provisional.csv`에 잠정 이력을 둔다. 기존 `history.csv`는 보존한다. 한 종목이라도 기준일의 자료가 빠지면 전체 순위 갱신을 보류한다. 잠정 브리핑은 관찰 후보를 표시한다. 확정 성과는 갱신하지 않는다.

비공개 작업 디렉터리의 `--confirmed`는 검토 가격 파일 `ALPHAPULSE_KRX_REGULAR_PRICE_FILE`과 `ALPHAPULSE_KRX_REGULAR_PRICE_SHA256`, 기존 s8-agent의 검증된 공식 개장 달력 `ALPHAPULSE_KRX_CALENDAR_FILE`과 `ALPHAPULSE_KRX_CALENDAR_SHA256`, 검토 코드 리비전 `ALPHAPULSE_QUANT_CODE_SHA`를 읽는다. 거래일, 종목, KRX 정규장 OHLC 원주가, 최초 확인 시각, 확정·보존 근거와 원본 해시를 기록한다. 가격표에 있는 날짜 가운데 공식 달력이 확인한 가장 최근 거래일을 택한다. 공식 달력에서 뽑은 연속 26일을 모든 대상 종목의 가격·수급과 대조한다. 모든 종목에서 같은 개장일이 빠져도 확정 순위는 갱신하지 않는다.

`data_krx_regular.csv`, `score_trend_krx_regular.csv`, `history_krx_regular.csv`와 비공개 전달용 `data/quant_confirmed.json`은 확정 분석에만 사용한다. 이전 완전본은 검증 실패 후에도 읽을 수 있고, 같은 날짜의 확정본 변경은 별도 정정 검토 대상이다. 공개 GitHub Actions에는 확정 파일을 연결하지 않는다. s8-agent는 승인된 비공개 전달 경로가 생기면 확정 파일을 별도 캐시에 보존하고 잠정 결과와 기준일을 나누어 표시한다.

KRX Open API가 우선 공급 후보다. 계정 소유자가 [이용 방법][7]에 따라 로그인과 본인인증을 마친 뒤 인증키와 **유가증권 일별매매정보**, **코스닥 일별매매정보**의 활용을 각각 신청한다. 승인 전에 정규장 OHLC 원주가 보장, 06:00 KST 이전 게시·사후 정정 시각, 비공개 보관·파생 분석·표시 범위, 비용을 확인한다. 공개 약관에는 키당 하루 10,000회 한도, 비상업 목적, 화면 출처 표기, 제3자 제공 제한이 있다. 현재 검토 파일은 KRX 과거일 원본에 대한 계약을 유지한다. Open API 공급 연결은 별도 승인 대상이다. [서비스 목록][8] · [KRX API 이용약관][4]

기존 실적은 보존한다. 확정값을 다음 날 이후에 알게 된 신호는 그 전 종가에 이미 진입했다고 가정하는 기존 Quant 성과 계산에서 보류한다. s8-agent의 7거래일 정정 준비는 확인한 원본 ID를 기준으로 진행하며, 서로 다른 원본 리비전과 나중에 수집된 Quant 이력을 구분한다. [P0 조사 #80][6]

[1]: https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd?screenId=MDCSTAT015
[2]: https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/investor_trade_by_stock_daily/chk_investor_trade_by_stock_daily.py
[3]: https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_daily_itemchartprice/inquire_daily_itemchartprice.py
[4]: https://openapi.krx.co.kr/contents/OPP/INFO/OPPINFO002.jsp
[6]: https://github.com/songyk544-ctrl/s8-agent/issues/80#issuecomment-7306274023
[7]: https://openapi.krx.co.kr/contents/OPP/INFO/OPPINFO003.jsp
[8]: https://openapi.krx.co.kr/contents/OPP/INFO/service/OPPINFO004.cmd
