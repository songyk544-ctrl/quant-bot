# KRX 정규장 확정 일봉

과거 확정 Quant 일봉은 KRX 정규장 OHLC 원주가를 사용한다. KIS 투자자 동향 요청 `FHPTJ04160001`의 `J`와 `stck_clpr`는 종가의 정규장 확정 근거가 될 수 없다. 기존 수정주가 입력 `0` 대신 공급자 예제에서 안내하는 공란으로 수급을 요청하고, 수급 수량을 사용하는 기존 산식은 승인된 KRX 종가를 곱한다. KIS 기간별 시세 `FHKST03010100`의 원주가 플래그 `1`은 별도 계약이다. [KRX 일별 시세][1] · [KIS 투자자 동향 예제][2] · [KIS 기간별 시세 예제][3]

기존 `scraper.py`의 기본 실행은 KIS 수집을 사용한다. `data.csv`와 `score_trend.csv`에 잠정 상태·기준일·전체 종목 수를 기록하고 `history_provisional.csv`에 잠정 이력을 둔다. 기존 `history.csv`는 보존한다. 한 종목이라도 기준일의 자료가 빠지면 전체 순위 갱신을 보류한다. 잠정 브리핑은 관찰 후보를 표시한다. 확정 성과는 갱신하지 않는다.

비공개 작업 디렉터리의 `--confirmed`는 검토 가격 파일 `ALPHAPULSE_KRX_REGULAR_PRICE_FILE`과 `ALPHAPULSE_KRX_REGULAR_PRICE_SHA256`, 기존 s8-agent의 검증된 공식 개장 달력 `ALPHAPULSE_KRX_CALENDAR_FILE`과 `ALPHAPULSE_KRX_CALENDAR_SHA256`, 검토 코드 리비전 `ALPHAPULSE_QUANT_CODE_SHA`를 읽는다. 거래일, 종목, KRX 정규장 OHLC 원주가, 최초 확인 시각, 확정·보존 근거와 원본 해시를 기록한다. 가격표에 있는 날짜 가운데 공식 달력이 확인한 가장 최근 거래일을 택한다. 공식 달력에서 뽑은 연속 26일을 모든 대상 종목의 가격·수급과 대조한다. 모든 종목에서 같은 개장일이 빠져도 확정 순위는 갱신하지 않는다.

`data_krx_regular.csv`, `score_trend_krx_regular.csv`, `history_krx_regular.csv`와 비공개 전달용 `data/quant_confirmed.json`은 확정 분석에만 사용한다. 이전 완전본은 검증 실패 후에도 읽을 수 있고, 같은 날짜의 확정본 변경은 별도 정정 검토 대상이다. 공개 GitHub Actions에는 확정 파일을 연결하지 않는다. s8-agent는 승인된 비공개 전달 경로가 생기면 확정 파일을 별도 캐시에 보존하고 잠정 결과와 기준일을 나누어 표시한다.

KRX Open API가 우선 공급 후보다. 2026-12-02 사용자가 **유가증권·코스닥 일별매매정보**와 **KOSPI·KOSDAQ 시리즈 일별시세정보**의 키와 서비스 승인을 확인했다. 정규장 원주가와 시점별 가용성, 시가총액·거래량·거래대금 기준, 정정·보관·파생 분석 이용 범위는 제한 검증 후 확정한다. 키는 기존 비공개 환경 또는 보안 저장소의 `ALPHAPULSE_KRX_API_KEY`로 관리한다. 공개 Quant-bot에는 키나 조회기를 연결하지 않는다. [서비스 목록][8] · [KRX API 이용약관][4]

s8-agent #101에서 7거래일, 최신 거래일 세 시점, 250번째 거래일 표본을 합한 최대 30회 KRX 조회안을 검토한다. 이후 기존 비공개 수집 경로에서 검토 완료된 확정 가격을 한 번 고정하고 두 저장소가 같은 원본 SHA-256과 리비전을 읽는 구조를 검토한다. KIS는 현재가·장중 및 장후 관측·공식 투자자 수급을 공급한다. 기존 점수식과 가중치는 유지한다. [비공개 검증 Draft][12]

## 현재가 진입 판단과 종가 확인

장중·애프터마켓 체결을 정상 시장 관측으로 인정한다. 현재가 기반 잠정 Quant는 거래소·세션·시각을 표시해 진입 적합성 판단에 쓸 수 있다. 이 Draft의 `현재가` 열에는 최신 KIS 투자자 동향 일봉 가격이 들어간다. 조회 시점의 현재가(`stck_prpr`)는 별도 조회에서 얻는다. 두 경로를 연결할 때 기존 시세 조회를 재사용하고, 검증된 종가·이동평균과 현재가를 비교해 표시한다. 장후 관측과 KRX 정규장 확정 봉은 종목·거래일·거래소·세션별로 별도 보존한다. 과거 확정 정규장 일봉에 장후 값이 들어가는 경우를 혼입 오류로 분류한다. [KRX 시세 정의][1] · [KIS 거래 구분][11]

KIS **주식현재가 시세2**(`FHPST01010000`, `inquire-price-2`)에는 전일 종가 `stck_prdy_clpr`가 있다. `J`는 KRX를 지정한다. 정규장 원종가 보장과 다음 거래일 06:00 또는 실제 개장 시점의 기준일 전환은 공개 명세에서 확인되지 않았다. 승인 후 두 시점의 응답을 공식 KRX 과거일 자료와 대조한다. 근거를 확보해도 이 필드로 확인하는 범위는 전일 종가 한 값이다. KRX Open API의 주 공급원 채택은 사용자 신청·승인 이후 검토한다. [시세2 요청][9] · [시세2 응답][10]

기존 실적은 보존한다. 확정값을 다음 날 이후에 알게 된 신호는 그 전 종가에 이미 진입했다고 가정하는 기존 Quant 성과 계산에서 보류한다. s8-agent의 7거래일 정정 준비는 확인한 원본 ID를 기준으로 진행하며, 서로 다른 원본 리비전과 나중에 수집된 Quant 이력을 구분한다. [P0 조사 #80][6]

[1]: https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd?screenId=MDCSTAT015
[2]: https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/investor_trade_by_stock_daily/chk_investor_trade_by_stock_daily.py
[3]: https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_daily_itemchartprice/inquire_daily_itemchartprice.py
[4]: https://openapi.krx.co.kr/contents/OPP/INFO/OPPINFO002.jsp
[6]: https://github.com/songyk544-ctrl/s8-agent/issues/80#issuecomment-7306274023
[7]: https://openapi.krx.co.kr/contents/OPP/INFO/OPPINFO003.jsp
[8]: https://openapi.krx.co.kr/contents/OPP/INFO/service/OPPINFO004.cmd

[9]: https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_price_2/inquire_price_2.py
[10]: https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_price_2/chk_inquire_price_2.py
[11]: https://securities.koreainvestment.com/main/customer/tradetransfer/_static/TF04da010000.jsp
[12]: https://github.com/songyk544-ctrl/s8-agent/pull/101
