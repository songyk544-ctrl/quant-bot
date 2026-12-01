# KRX 정규장 확정 일봉

Quant는 KRX 정규장 확정 OHLC와 원주가를 사용한다. KIS 투자자 동향 요청 `FHPTJ04160001`의 `J`와 `stck_clpr`는 종가의 정규장 확정 근거가 될 수 없다. 기존 수정주가 입력 `0` 대신 공급자 예제에서 안내하는 공란으로 수급을 요청하고, 수급 수량을 사용하는 기존 산식은 승인된 KRX 종가를 곱한다. KIS 기간별 시세 `FHKST03010100`의 원주가 플래그 `1`은 별도 계약이다. [KRX 일별 시세][1] · [KIS 투자자 동향 예제][2] · [KIS 기간별 시세 예제][3]

기존 scraper 진입점은 검토 파일 경로 `ALPHAPULSE_KRX_REGULAR_PRICE_FILE`과 파일 해시 `ALPHAPULSE_KRX_REGULAR_PRICE_SHA256`를 함께 읽는다. 필요한 기록은 거래일·종목·OHLC 원주가, `KRX`와 `regular`, 확인 시각, 확정 근거, 보존 권한 근거, 원본 해시다. 직전 26거래일 가격을 동일한 기준으로 연결할 수 없으면 전 종목 확정 신호와 성과 파일 갱신을 보류한다. 같은 날짜 캐시도 당시 확정 파일 해시를 확인한다. 기존 `history.csv`는 원본으로 보관하고 확정 일봉과 수급을 결합한 이력은 `history_krx_regular.csv`에 유지한다. 이미 확정한 가격과 다른 값은 정정 검토 대상으로 보류한다.

KRX는 과거일 정규장 가격과 당일 화면의 장후 표시를 구분한다. KRX API는 별도 신청·이용 조건이 있고, 금융위 공개 시세의 다음 영업일 13:00 이후 갱신과 이용 조건은 별도다. 금융위 자료는 공공누리 제4유형과 무단 재배포 제한이 있다. 승인된 KRX 검토 파일은 공개 정기 CSV 게시와 분리된 비공개 작업 디렉터리에서만 사용한다. 공개 정기 실행에는 새 공급 경로를 연결하지 않았다. 운영 적용 시 별도 승인된 자료와 배포 범위를 확인한다. [KRX API 이용약관][4] · [금융위 시세정보][5]

기존 실적은 보존한다. 확정값을 다음 날 이후에 알게 된 신호는 그 전 종가에 이미 진입했다고 가정하는 기존 Quant 성과 계산에서 보류한다. s8-agent의 7거래일 정정 준비는 확인한 원본 ID를 기준으로 진행하며, 서로 다른 원본 리비전과 나중에 수집된 Quant 이력을 구분한다. [P0 조사 #80][6]

[1]: https://data.krx.co.kr/contents/MDC/MDI/outerLoader/index.cmd?screenId=MDCSTAT015
[2]: https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/investor_trade_by_stock_daily/chk_investor_trade_by_stock_daily.py
[3]: https://github.com/koreainvestment/open-trading-api/blob/main/examples_llm/domestic_stock/inquire_daily_itemchartprice/inquire_daily_itemchartprice.py
[4]: https://openapi.krx.co.kr/contents/OPP/INFO/OPPINFO002.jsp
[5]: https://www.data.go.kr/data/15094808/openapi.do
[6]: https://github.com/songyk544-ctrl/s8-agent/issues/80#issuecomment-7306274023
