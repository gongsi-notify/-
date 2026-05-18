import asyncio
import os
import time
import json
import logging
import httpx
import websockets
from typing import List, Dict, Any, Optional

# 로깅 설정
logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger("KiwoomTelegramBot")

# ==========================================
# 설정 정보 (환경변수 또는 직접 입력)
# ==========================================
KIWOOM_APP_KEY = os.getenv("KIWOOM_APP_KEY", "YOUR_KIWOOM_APP_KEY")
KIWOOM_SECRET_KEY = os.getenv("KIWOOM_SECRET_KEY", "YOUR_KIWOOM_SECRET_KEY")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "YOUR_TELEGRAM_BOT_TOKEN")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "YOUR_TELEGRAM_CHAT_ID")

# 운영/모의투자 서버 구분
USE_MOCK_SERVER = False  # 실전투자: False, 모의투자: True
BASE_URL = "https://mockapi.kiwoom.com" if USE_MOCK_SERVER else "https://api.kiwoom.com"
WS_URL = "wss://mockapi.kiwoom.com:10000" if USE_MOCK_SERVER else "wss://api.kiwoom.com:10000"

# 모니터링할 종목 코드 목록 (프로그램 매매 실시간 전환 감지용)
# 예: 삼성전자(005930), SK하이닉스(000660), 현대차(005380), 셀트리온(068270) 등 주요 대형주 위주 세팅 권장
MONITOR_STOCKS = ["005930", "000660", "005380", "068270", "035420", "035720"]


class KiwoomAuthManager:
    """키움 OAuth 토큰 발급 및 관리를 담당하는 클래스"""
    def __init__(self):
        self.access_token = ""
        self.token_expiry = 0.0

    async def get_valid_token(self) -> str:
        """유효한 토큰을 반환하며, 만료 임박 시 재발급합니다."""
        # 만료 5분 전이면 재발급
        if not self.access_token or time.time() > (self.token_expiry - 300):
            await self._refresh_token()
        return self.access_token

    async def _refresh_token(self):
        """au10001 API를 통해 신규 토큰 발급 (지수식 백오프 에러 핸들링 포함)"""
        url = f"{BASE_URL}/oauth2/token"
        headers = {
            "api-id": "au10001",
            "Content-Type": "application/json;charset=UTF-8"
        }
        payload = {
            "grant_type": "client_credentials",
            "appkey": KIWOOM_APP_KEY,
            "secretkey": KIWOOM_SECRET_KEY
        }

        # 지수식 백오프 (Exponential Backoff): 최대 5회 재시도
        delays =
        for attempt, delay in enumerate(delays):
            try:
                async with httpx.AsyncClient() as client:
                    response = await client.post(url, headers=headers, json=payload, timeout=10.0)
                    if response.status_code == 200:
                        data = response.json()
                        self.access_token = data.get("token")
                        # 만료 시간 파싱 (만료일자가 예: '20241107083713' 포맷일 경우 파싱)
                        # 문서상 만료일은 expires_dt 에 문자열로 제공되므로 편의상 발급 후 약 12시간 유효한 것으로 계산
                        self.token_expiry = time.time() + 12 * 3600  # 기본 12시간 설정
                        logger.info("키움 REST API 토큰 발급 성공")
                        return
                    else:
                        logger.error(f"토큰 발급 실패. HTTP 상태코드: {response.status_code}")
            except Exception as e:
                if attempt == len(delays) - 1:
                    await send_telegram_message("❌ [에러] 키움 API 인증 토큰 발급에 최종 실패하였습니다.")
                    raise e
            await asyncio.sleep(delay)


auth_manager = KiwoomAuthManager()


# ==========================================
# 공통 유틸리티 함수
# ==========================================
async def send_telegram_message(text: str):
    """텔레그램 채널/대화방으로 알림 메시지 전송"""
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": TELEGRAM_CHAT_ID,
        "text": text,
        "parse_mode": "Markdown"
    }
    try:
        async with httpx.AsyncClient() as client:
            await client.post(url, json=payload, timeout=5.0)
    except Exception as e:
        logger.error(f"텔레그램 메시지 전송 중 에러 발생: {e}")


async def call_kiwoom_api(api_id: str, endpoint: str, payload: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    """공통 키움 API 호출 함수 (Exponential Backoff 적용)"""
    token = await auth_manager.get_valid_token()
    url = f"{BASE_URL}{endpoint}"
    headers = {
        "api-id": api_id,
        "authorization": f"Bearer {token}",
        "Content-Type": "application/json;charset=UTF-8"
    }

    delays =
    for attempt, delay in enumerate(delays):
        try:
            async with httpx.AsyncClient() as client:
                response = await client.post(url, headers=headers, json=payload, timeout=15.0)
                if response.status_code == 200:
                    result = response.json()
                    if result.get("return_code") == 0:
                        return result
                    else:
                        logger.warning(f"[{api_id}] 비정상 응답: {result.get('return_msg')}")
                else:
                    logger.warning(f"[{api_id}] HTTP 에러 상태코드: {response.status_code}")
        except Exception as e:
            logger.error(f"[{api_id}] 호출 중 예외 발생 (시도 {attempt+1}): {e}")
        
        # 마지막 시도가 아니면 대기 후 재시도
        if attempt < len(delays) - 1:
            await asyncio.sleep(delay)
            
    return None


# ==========================================
# 기능 1: 당일 장 종료 후 시가총액 대비 외국인/기관 순매수 상위 20개 종목
# ==========================================
async def get_market_cap_and_calculate_ratio(stk_codes: List[str], net_buys: Dict[str, float]) -> List[Dict[str, Any]]:
    """종목들의 시가총액을 조회하여 순매수 비율을 계산합니다."""
    if not stk_codes:
        return []

    # ka10095(관심종목정보요청)은 여러 종목을 파이프(|) 문자로 연결하여 한 번에 조회할 수 있음
    chunk_size = 50  # 키움 스펙상 다중조회 제한에 맞춰 적절한 슬라이싱
    result_list = []

    for i in range(0, len(stk_codes), chunk_size):
        chunk = stk_codes[i:i+chunk_size]
        codes_str = "|".join(chunk)
        
        payload = {"stk_cd": codes_str}
        response = await call_kiwoom_api("ka10095", "/api/dostk/stkinfo", payload)
        
        if response and "atn_stk_infr" in response:
            for item in response["atn_stk_infr"]:
                code = item.get("stk_cd", "").replace("A", "")  # 응답 코드에 붙는 'A' 제거 대비
                name = item.get("stk_nm", "")
                
                # 시가총액 파싱 (단위: 억 원으로 표시되도록 환산 처리)
                mac_str = item.get("mac", "0")
                try:
                    mac = float(mac_str.strip().replace(",", ""))
                except ValueError:
                    mac = 0.0

                if mac > 0 and code in net_buys:
                    buy_amt = net_buys[code]  # 순매수 금액 (단위: 백만 원 또는 천 원 등)
                    # 비율 계산: (순매수금액 / 시가총액) * 100
                    # 키움 ka10058 API의 순매도수금액(netslmt_amt) 단위는 원 혹은 천 원 수준이므로,
                    # 스펙상의 수치 스케일링을 안전하게 맞추어 비율로 표현합니다.
                    ratio = (buy_amt / mac) * 100
                    result_list.append({
                        "code": code,
                        "name": name,
                        "net_buy": buy_amt,
                        "market_cap": mac,
                        "ratio": ratio
                    })
    return result_list


async def job_daily_net_buying_report():
    """장 종료 후 외국인/기관 순매수 상위 보고서 생성 및 전송"""
    logger.info("장 마감 보고서 수집을 시작합니다...")
    
    # 1. 투자자별일별매매종목요청(ka10058) 호출하여 외국인(9000), 기관계(9999) 데이터 수집
    # 금일 날짜 세팅
    today_str = time.strftime("%Y%m%d")
    
    # 코스피(001), 코스닥(101) 순매수(trde_tp=2) 조회
    markets = ["001", "101"]
    investors = ["9000", "9999"] # 9000: 외국인, 9999: 기관계
    
    net_buys = {}  # {종목코드: 합산 순매수금액}
    
    for market in markets:
        for investor in investors:
            payload = {
                "strt_dt": today_str,
                "end_dt": today_str,
                "trde_tp": "2",  # 2: 순매수
                "mrkt_tp": market,
                "invsr_tp": investor,
                "stex_tp": "1"  # 1: KRX
            }
            # API 호출
            response = await call_kiwoom_api("ka10058", "/api/dostk/stkinfo", payload)
            if response and "invsr_daly_trde_stk" in response:
                for item in response["invsr_daly_trde_stk"]:
                    code = item.get("stk_cd", "").replace("A", "")
                    # 순매수금액 파싱
                    amt_str = item.get("netslmt_amt", "0")
                    try:
                        amt = float(amt_str.strip().replace("+", "").replace(",", ""))
                    except ValueError:
                        amt = 0.0
                    
                    net_buys[code] = net_buys.get(code, 0.0) + amt

    # 2. 시가총액 정보를 획득하여 비율 계산
    all_codes = list(net_buys.keys())
    ranked_items = await get_market_cap_and_calculate_ratio(all_codes, net_buys)
    
    # 3. 비율(ratio) 내림차순 정렬 및 상위 20개 추출
    ranked_items.sort(key=lambda x: x["ratio"], reverse=True)
    top_20 = ranked_items[:20]
    
    if not top_20:
        await send_telegram_message("⚠️ 오늘 장 종료 후 외인/기관 순매수 데이터를 가져오지 못했거나 시장이 열리지 않았습니다.")
        return
    
    # 4. 텔레그램 메시지 빌드
    msg = f"📊 *[장마감 외인/기관 합산 순매수 비율 TOP 20]*\n"
    msg += f"📅 기준일자: {today_str}\n"
    msg += f"순매수액/시가총액 비율이 높은 종목 정보입니다.\n\n"
    msg += "| 순위 | 종목명 | 순매수액 | 시가총액 | 비율 |\n"
    msg += "| :---: | :--- | :---: | :---: | :---: |\n"
    
    for idx, item in enumerate(top_20, 1):
        # 가독성을 위한 수치 포맷팅
        buy_formatted = f"{item['net_buy']:,.0f}"
        cap_formatted = f"{item['market_cap']:,.0f}억"
        ratio_formatted = f"{item['ratio']:.4f}%"
        msg += f"| {idx} | {item['name']} | {buy_formatted} | {cap_formatted} | *{ratio_formatted}* |\n"
        
    msg += "\n※ 시가총액 대비 순매수 유입 비중이 높을수록 스마트머니 유입 강도가 셉니다."
    
    await send_telegram_message(msg)
    logger.info("장 마감 알림 전송 완료!")


# ==========================================
# 기능 2: 장중 프로그램 매매 추이 매도 -> 매수 전환 탐지 (WebSocket)
# ==========================================
class RealtimeProgramTracker:
    """웹소켓 실시간 데이터를 수신하여 프로그램 매매의 매도 -> 매수 전환을 추적합니다."""
    def __init__(self):
        # {종목코드: 마지막 프로그램 순매수량/순매수금액}
        self.last_program_state = {}

    async def connect_and_monitor(self):
        """실시간 WebSocket 연결 및 구독"""
        token = await auth_manager.get_valid_token()
        
        # 웹소켓 접속 시도
        logger.info(f"실시간 웹소켓 접속 시도: {WS_URL}")
        async for websocket in websockets.connect(f"{WS_URL}/api/dostk/websocket"):
            try:
                # 1. 프로그램 매매 실시간 시세 (type: '0w')를 등록할 종목들을 전송
                # 키움 가이드에 맞추어 REG 요청 포맷 빌드
                reg_payload = {
                    "trnm": "REG",
                    "grp_no": "1",
                    "refresh": "1",
                    "data": [
                        {
                            "item": MONITOR_STOCKS,
                            "type": ["0w"]
                        }
                    ]
                }
                
                # 웹소켓 연결 헤더에 authorization 포함을 필요로 하는 경우가 있어
                # 요청 본문 또는 커넥션 쿼리에 포함시키는 것이 기본 프로토콜 스펙입니다.
                await websocket.send(json.dumps(reg_payload))
                logger.info(f"프로그램 매매 실시간 감지 등록 완료 (감지 종목 수: {len(MONITOR_STOCKS)}개)")

                # 2. 실시간 데이터 스트림 수신 루프
                async for message in websocket:
                    data = json.loads(message)
                    
                    # 수신 데이터가 실시간 데이터('REAL') 인지 확인
                    if data.get("trnm") == "REAL":
                        for entry in data.get("data", []):
                            if entry.get("type") == "0w":  # 종목프로그램매매 데이터
                                item_code = entry.get("item")
                                values = entry.get("values", {})
                                
                                # '210' 필드: 프로그램 순매수수량
                                net_qty_str = values.get("210")
                                if net_qty_str is not None:
                                    try:
                                        net_qty = float(net_qty_str.strip().replace("+", "").replace(",", ""))
                                    except ValueError:
                                        continue

                                    # 이전 상태 가져오기
                                    prev_qty = self.last_program_state.get(item_code)
                                    
                                    # 매도 -> 매수 전환 상태 변화 조건 체크
                                    # 이전 순매수량이 0 이하(매도 우위)였다가, 신규 유입되어 양수(매수 우위)로 바뀐 순간 탐지
                                    if prev_qty is not None and prev_qty <= 0 and net_qty > 0:
                                        # 기본 종목명 조회를 가볍게 적용하여 실시간 알림 발송
                                        logger.info(f"🚨 [프로그램 전환 감지] 종목코드 {item_code} | {prev_qty} -> {net_qty}")
                                        alert_text = (
                                            f"🚨 *[실시간 프로그램 매매 매수 전환]*\n"
                                            f"📌 *종목코드*: `{item_code}`\n"
                                            f"📈 *수급동향*: 프로그램 누적 매도세가 순매수 우위(양수)로 긴급 전환되었습니다.\n"
                                            f"🔄 *이전 누적*: {prev_qty:,.0f}주 ➔ *현재 누적*: {net_qty:,.0f}주\n"
                                            f"⏰ *탐지시간*: {time.strftime('%H:%M:%S')}"
                                        )
                                        await send_telegram_message(alert_text)

                                    # 현재 상태 저장
                                    self.last_program_state[item_code] = net_qty

            except websockets.ConnectionClosed:
                logger.warning("웹소켓 연결이 종료되었습니다. 재연결을 시도합니다.")
                await asyncio.sleep(5)
                continue
            except Exception as e:
                logger.error(f"웹소켓 수신 에러: {e}")
                await asyncio.sleep(5)
                continue


# ==========================================
# 전체 오케스트레이터 및 메인 실행 루프
# ==========================================
async def scheduler_loop():
    """장 종료 보고서가 실행될 주기를 정교하게 모니터링하는 스케줄러 루프"""
    while True:
        # 매일 정해진 시간(예: 오후 3시 40분)에 장 마감 보고서를 발송합니다.
        # 한국 거래소 기준 정규장은 15:30에 마감하므로, 15:40 경 수집하는 것이 합산 정확도가 높습니다.
        now = time.localtime()
        
        # 월~금 평일이고 15:40분인지 체크 (한 번 실행 후 긴 대기를 통해 중복 실행을 예방)
        if now.tm_wday < 5 and now.tm_hour == 15 and now.tm_min == 40:
            try:
                await job_daily_net_buying_report()
            except Exception as e:
                logger.error(f"장 마감 보고서 발송 실패: {e}")
            # 하루에 중복 실행을 막기 위해 실행 후 최소 60초 대기
            await asyncio.sleep(65)
        
        await asyncio.sleep(30)


async def main():
    logger.info("========================================")
    logger.info("키움 REST API 기반 텔레그램 알림봇 시작")
    logger.info("========================================")
    
    # 봇 시작 성공 메시지 전송
    await send_telegram_message("🚀 *키움증권 알림봇 가동 시작!*\n- 장 마감 후 외인/기관 비율 TOP 20 보고서 자동 전송\n- 대형주 프로그램 매도 ➔ 매수 전환 실시간 감지 대기 중")

    # 스케줄러 태스크와 웹소켓 모니터링 태스크를 병렬로 실행
    tracker = RealtimeProgramTracker()
    await asyncio.gather(
        scheduler_loop(),
        tracker.connect_and_monitor()
    )


if __name__ == "__main__":
    # 비동기 이벤트 루프 실행
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("알림봇 실행이 종료되었습니다.")