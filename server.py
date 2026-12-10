#!/usr/bin/env python3
"""노마짐 연결 프로토타입 서버 (설치할 것 없음, 파이썬만 있으면 됨)

실행:  python3 server.py
  - 코치 대시보드 : http://localhost:8780/coach
  - 부스(웹캠)    : http://localhost:8780/booth
  - 회원 모바일   : 폰에서 QR 찍기 (같은 와이파이)  또는  http://<노트북 IP>:8780/m

화면끼리는 /api/stream(SSE)로 실시간 연결돼요. 상태는 서버 메모리에만 있고,
코치 화면의 '처음부터' 버튼이나 /api/reset 으로 초기화돼요.
"""
import json, os, queue, socket, sys, threading, time
from http.server import ThreadingHTTPServer, SimpleHTTPRequestHandler

PORT = int(sys.argv[1]) if len(sys.argv) > 1 else 8780
ROOT = os.path.dirname(os.path.abspath(__file__))


def lan_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(('10.255.255.255', 1))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return '127.0.0.1'


IP = lan_ip()


def initial_state():
    return {
        'stage': 'idle',          # idle → arrived → reserved → prepared → waiting → live → ended → sent → done
        'booking': None,          # {'time','place','cls'}
        'condition': {'body': '보통이에요', 'mood': '같이 힘내고 싶어요', 'sleep': '6:10', 'hr': 64},
        'cheer': {'mode': '조용히', 'local': True, 'remote': True},
        'changed': [],            # 회원이 바꾼 항목 (코치 화면 표시용)
        'liveStart': None,
        'focus': False,           # 코치가 정현 개인 패널을 열었는지
        'coachMsgs': [],          # 수업 중 코치가 보낸 메시지
        'booth': {'reps': {}, 'good': {}, 'errs': {}, 'last': None, 'hr': 128},
        'report': None,           # 코치가 보낸 리포트
        'feedback': None,         # 회원이 남긴 '오늘 어땠어요'
        'ip': IP, 'port': PORT,
        'v': 0,
    }


STATE = initial_state()
LOCK = threading.Lock()
CLIENTS = []


def broadcast():
    data = json.dumps(STATE, ensure_ascii=False)
    for q in list(CLIENTS):
        try:
            q.put_nowait(data)
        except Exception:
            pass


def merge(dst, src):
    for k, v in src.items():
        if isinstance(v, dict) and isinstance(dst.get(k), dict):
            merge(dst[k], v)
        else:
            dst[k] = v


class H(SimpleHTTPRequestHandler):
    def __init__(self, *a, **kw):
        super().__init__(*a, directory=ROOT, **kw)

    def log_message(self, fmt, *args):
        pass

    def end_headers(self):
        self.send_header('Cache-Control', 'no-store')
        super().end_headers()

    def _json(self, obj, code=200):
        b = json.dumps(obj, ensure_ascii=False).encode()
        self.send_response(code)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(b)))
        self.end_headers()
        self.wfile.write(b)

    def do_GET(self):
        path = self.path.split('?')[0]
        alias = {'/': '/index.html', '/m': '/m.html', '/coach': '/coach.html', '/booth': '/booth/index.html'}
        if path in alias:
            self.path = alias[path] + (('?' + self.path.split('?', 1)[1]) if '?' in self.path else '')
            return super().do_GET()
        if path == '/api/state':
            with LOCK:
                return self._json(STATE)
        if path == '/api/stream':
            self.send_response(200)
            self.send_header('Content-Type', 'text/event-stream')
            self.send_header('Connection', 'keep-alive')
            self.end_headers()
            q = queue.Queue()
            CLIENTS.append(q)
            try:
                with LOCK:
                    first = json.dumps(STATE, ensure_ascii=False)
                self.wfile.write(f'data: {first}\n\n'.encode())
                self.wfile.flush()
                while True:
                    try:
                        data = q.get(timeout=15)
                        self.wfile.write(f'data: {data}\n\n'.encode())
                    except queue.Empty:
                        self.wfile.write(b': ping\n\n')
                    self.wfile.flush()
            except Exception:
                pass
            finally:
                if q in CLIENTS:
                    CLIENTS.remove(q)
            return
        return super().do_GET()

    def do_POST(self):
        path = self.path.split('?')[0]
        n = int(self.headers.get('Content-Length') or 0)
        body = json.loads(self.rfile.read(n) or b'{}') if n else {}
        with LOCK:
            if path == '/api/reset':
                STATE.clear()
                STATE.update(initial_state())
            elif path == '/api/patch':
                merge(STATE, body)
            elif path == '/api/push':          # 리스트에 항목 추가: {"key":"coachMsgs","item":{...}}
                STATE.setdefault(body['key'], []).append(body['item'])
            else:
                return self._json({'error': 'unknown'}, 404)
            STATE['v'] += 1
            snapshot = dict(STATE)
        broadcast()
        return self._json(snapshot)


if __name__ == '__main__':
    srv = ThreadingHTTPServer(('0.0.0.0', PORT), H)
    srv.daemon_threads = True
    print('\n  노마짐 연결 프로토타입 실행 중\n')
    print(f'  코치 대시보드  http://localhost:{PORT}/coach')
    print(f'  부스(웹캠)     http://localhost:{PORT}/booth')
    print(f'  회원 모바일    http://{IP}:{PORT}/m   (폰과 노트북이 같은 와이파이여야 해요)\n')
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
