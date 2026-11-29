"""Optional Chromium checks using the already installed websocket-client package."""
import base64
import json
import os
import pathlib
import subprocess
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlsplit

import websocket
from e2e import CLIENT, wait_until


class CDP:
    def __init__(self, url):
        self.ws = websocket.create_connection(url, timeout=8, suppress_origin=True)
        self.ident = 0
        self.urls = set()
        self.errors = []
        self.console_errors = []
        self.statuses = {}

    def call(self, method, **parameters):
        self.ident += 1
        self.ws.send(json.dumps({"id":self.ident,"method":method,"params":parameters}))
        while True:
            msg = json.loads(self.ws.recv())
            if msg.get("id") == self.ident:
                if "error" in msg:
                    raise AssertionError(msg["error"])
                return msg.get("result",{})
            event, p = msg.get("method"), msg.get("params",{})
            if event == "Runtime.exceptionThrown":
                self.errors.append(p["exceptionDetails"].get("text"))
            if event == "Runtime.consoleAPICalled" and p.get("type") in {"error", "assert"}:
                self.console_errors.append([item.get("value", item.get("description")) for item in p["args"]])
            if event == "Log.entryAdded" and p["entry"].get("level") == "error":
                self.console_errors.append(p["entry"])
            if event == "Network.requestWillBeSent":
                self.urls.add(p["request"]["url"])
            if event == "Network.responseReceived":
                response=p["response"]
                self.statuses[response["url"]]=response["status"]

    def evaluate(self, expression):
        response = self.call("Runtime.evaluate",expression=expression,returnByValue=True,awaitPromise=True)
        if "exceptionDetails" in response:
            raise AssertionError(response["exceptionDetails"])
        return response["result"].get("value")


def validate_browser(chromium, base, tmp, evidence, generate):
    profile=tmp/"chromium"
    argv=[str(chromium),"--headless","--disable-gpu","--disable-background-networking","--disable-sync","--disable-extensions",
          "--no-first-run","--disable-default-apps","--remote-debugging-port=0",f"--user-data-dir={profile}","about:blank"]
    browser=subprocess.Popen(argv,stdin=subprocess.DEVNULL,stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL,
                             creationflags=subprocess.CREATE_NO_WINDOW if os.name=="nt" else 0)
    cdp=None
    try:
        active=profile/"DevToolsActivePort"
        port=wait_until(lambda:active.read_text().splitlines()[0] if active.is_file() and active.stat().st_size else None)
        with CLIENT.open(f"http://127.0.0.1:{port}/json/list",timeout=4) as response:
            targets=json.load(response)
        tab=next(t for t in targets if t["type"]=="page")
        cdp=CDP(tab["webSocketDebuggerUrl"])
        cdp.call("Page.enable")
        cdp.call("Runtime.enable")
        cdp.call("Network.enable")
        cdp.call("Emulation.setDeviceMetricsOverride",width=1600,height=1000,deviceScaleFactor=1,mobile=False)
        cdp.call("Page.navigate",url=base+"/")
        wait_until(lambda:cdp.evaluate("document.querySelectorAll('.replica').length === 4"),timeout=12)
        with ThreadPoolExecutor(max_workers=1) as pool:
            activity=pool.submit(generate)
            wait_until(lambda:cdp.evaluate("document.querySelector('#kpi-ttft').textContent !== '—'"),timeout=8)
            image=cdp.call("Page.captureScreenshot",format="png",fromSurface=True)
            (evidence/"dashboard.png").write_bytes(base64.b64decode(image["data"]))
            activity.result(timeout=8)
        cdp.evaluate("location.hash = '#preflight'; true")
        wait_until(lambda:cdp.evaluate("document.querySelector('#site-form [name=model]').value.length > 0"))
        cdp.evaluate("document.getElementById('preflight-run').click(); true")
        wait_until(lambda:cdp.evaluate("document.querySelectorAll('#probe-rows tr').length >= 20"))
        cdp.evaluate("document.getElementById('apply-kv').click(); true")
        wait_until(lambda:cdp.evaluate("location.hash === '#gateway' && document.querySelector('[name=\"routing.kv_capacity_tokens\"]')?.value === '65536'"))
        wait_until(lambda:cdp.evaluate("document.querySelectorAll('#mock-rows .mock-row').length === 4"))
        cdp.evaluate("location.hash = '#history'; true")
        wait_until(lambda:cdp.evaluate("document.querySelectorAll('#history-rows tr').length === 5 && document.querySelector('#history-comparison table') !== null"))
        cdp.call("Emulation.setDeviceMetricsOverride",width=430,height=900,deviceScaleFactor=1,mobile=True)
        cdp.evaluate("location.hash = '#monitor'; true")
        wait_until(lambda:cdp.evaluate("!document.querySelector('#page-monitor').hidden && document.documentElement.scrollWidth <= innerWidth"))
        origin=urlsplit(base)
        outside=sorted(u for u in cdp.urls if u.startswith(("http://","https://")) and urlsplit(u).netloc!=origin.netloc)
        assert outside==[],outside
        assert cdp.errors==[],cdp.errors
        for path in ("/","/app.js","/app.css","/favicon.svg"):
            assert cdp.statuses.get(base+path)==200,(path,cdp.statuses)
        return {"external_requests":0,"javascript_errors":0,"static_http_200":4,"dashboard_screenshot":"dashboard.png",
                "browser_paths":["monitor","preflight","gateway","history"],"mobile_430px_no_overflow":True,
                "debug_port":int(port),"pid":browser.pid}
    finally:
        if cdp:
            try:
                cdp.call("Browser.close")
            except (OSError,AssertionError,websocket.WebSocketException):
                pass
            cdp.ws.close()
        try:
            browser.wait(timeout=8)
        except subprocess.TimeoutExpired:
            browser.terminate()
            browser.wait(timeout=5)
