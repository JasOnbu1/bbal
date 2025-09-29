import asyncio
import aiohttp
import aiofiles
import os
import json
import random
from eth_utils import to_checksum_address


class BallFunBot:
    def __init__(self):
        self.wallets = []
        self.proxies = []
        self.ref_codes = []
        self.ref_code_usage = {}
        self.ref_code_limit = 100
        self.max_concurrent = 5
        self.batch_delay = 2  # giây
        asyncio.run(self.load_data())

    async def load_data(self):
        if os.path.exists("wallet.txt"):
            async with aiofiles.open("wallet.txt", mode='r') as f:
                content = await f.read()
                self.wallets = [to_checksum_address(line.strip()) for line in content.splitlines() if line.strip()]
            print(f"Loaded {len(self.wallets)} wallets")
        else:
            print("Không tìm thấy file wallet.txt")

        if os.path.exists("proxy.txt"):
            async with aiofiles.open("proxy.txt", mode='r') as f:
                content = await f.read()
                self.proxies = [line.strip() for line in content.splitlines() if line.strip()]
            print(f"Loaded {len(self.proxies)} proxies")
        else:
            print("Không tìm thấy file proxy.txt")

        if os.path.exists("coderef.txt"):
            async with aiofiles.open("coderef.txt", mode='r') as f:
                content = await f.read()
                self.ref_codes = [line.strip() for line in content.splitlines() if line.strip()]
            self.ref_code_usage = {code: 0 for code in self.ref_codes}
            print(f"Loaded {len(self.ref_codes)} ref codes (each limited to {self.ref_code_limit} uses)")
        else:
            print("Không tìm thấy file coderef.txt")

    def get_random_ref_code(self):
        available = [code for code in self.ref_codes if self.ref_code_usage.get(code, 0) < self.ref_code_limit]
        if not available:
            return None
        chosen = random.choice(available)
        self.ref_code_usage[chosen] += 1
        return chosen

    async def make_request(self, session, url, method='GET', headers=None, body=None, proxy=None):
        try:
            kwargs = {
                "headers": headers or {},
                "timeout": aiohttp.ClientTimeout(total=30)
            }
            if method.upper() == "POST" and body is not None:
                kwargs["json"] = body
            if proxy:
                kwargs["proxy"] = proxy

            async with session.request(method=method, url=url, **kwargs) as response:
                text = await response.text()
                try:
                    data = json.loads(text)
                except:
                    data = text
                return {"status": response.status, "data": data}
        except Exception as e:
            print(f"Lỗi request {url}: {str(e)}")
            return {"status": 0, "data": None}

    async def connect_wallet(self, session, wallet, proxy):
        ref_code = self.get_random_ref_code()
        if not ref_code:
            print(f"Hết ref_code khả dụng (đã dùng đủ {self.ref_code_limit} lần mỗi mã)")
            return None

        encoded_input = json.dumps({"0": {"json": {"wallet": wallet, "ref_code": ref_code}}})
        encoded_param = aiohttp.helpers.quote(encoded_input)
        url = f"https://b-ball.fun/api/trpc/user.getOrCreateUser?batch=1&input={encoded_param}"

        res = await self.make_request(session, url, method="GET", proxy=proxy)
        if res["status"] == 200 and isinstance(res["data"], list):
            try:
                return res["data"][0]["result"]["data"]["json"]
            except:
                return None
        return None

    def build_cookie(self, wallet):
        return f'wagmi.recentConnectorId="com.okex.wallet"; wagmi.store={{"state":{{"connections":{{"__type":"Map","value":[["e2ca6a447fd",{{"accounts":["{wallet}"],"chainId":8453,"connector":{{"id":"okx","name":"OKX Wallet","type":"injected","uid":"e2ca6a447fd"}}}}],["7fd11865b05",{{"accounts":["{wallet}"],"chainId":8453,"connector":{{"id":"com.okex.wallet","name":"OKX Wallet","type":"injected","uid":"7fd11865b05"}}}}]]}},"chainId":8453,"current":"7fd11865b05"}},"version":2}}'

    async def verify_task(self, session, wallet, proxy):
        headers = {
            "Cookie": self.build_cookie(wallet),
            "trpc-accept": "application/jsonl",
            "x-trpc-source": "nextjs-react",
            "Content-Type": "application/json"
        }
        body = {"0": {"json": {"wallet": wallet}}}
        res = await self.make_request(session, "https://b-ball.fun/api/trpc/user.verifyTask?batch=1", method="POST", headers=headers, body=body, proxy=proxy)

        if res["status"] == 200:
            response_str = json.dumps(res["data"])
            return {"success": True, "taskCompleted": "Task completed" in response_str}
        return {"success": False, "taskCompleted": False}

    async def claim_card(self, session, wallet, proxy, card_id=1):
        headers = {
            "Cookie": self.build_cookie(wallet),
            "trpc-accept": "application/jsonl",
            "x-trpc-source": "nextjs-react",
            "Content-Type": "application/json"
        }
        body = {"0": {"json": {"wallet": wallet, "card_id": card_id}}}
        res = await self.make_request(session, "https://b-ball.fun/api/trpc/user.claimCard?batch=1", method="POST", headers=headers, body=body, proxy=proxy)
        return res["status"] == 200

    async def process_wallet(self, session, wallet, proxy_index):
        proxy = self.proxies[proxy_index % len(self.proxies)]
        short_wallet = wallet[:6] + "..." + wallet[-4:]

        connect_result = await self.connect_wallet(session, wallet, proxy)
        if not connect_result:
            return {"wallet": short_wallet, "success": False, "step": "connect"}

        verify_result = await self.verify_task(session, wallet, proxy)
        if not verify_result["success"]:
            return {"wallet": short_wallet, "success": False, "step": "verify"}

        if verify_result["taskCompleted"]:
            await asyncio.sleep(1)
            claimed = await self.claim_card(session, wallet, proxy)
            if claimed:
                return {"wallet": short_wallet, "success": True, "step": "completed"}
            else:
                return {"wallet": short_wallet, "success": False, "step": "claim"}
        else:
            return {"wallet": short_wallet, "success": False, "step": "task_not_ready"}

    def chunk_array(self, array, size):
        return [array[i:i + size] for i in range(0, len(array), size)]

    async def process_batch(self, session, wallets, start_index):
        tasks = [self.process_wallet(session, wallet, start_index + i) for i, wallet in enumerate(wallets)]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        processed = []
        for i, result in enumerate(results):
            if isinstance(result, Exception):
                processed.append({"wallet": wallets[i], "result": {"success": False, "step": "exception"}})
            else:
                processed.append({"wallet": wallets[i], "result": result})
        return processed

    async def run(self):
        if not self.wallets:
            print("Không có ví nào để xử lý")
            return
        if not self.proxies:
            print("Không có proxy nào để sử dụng")
            return

        print(f"Đang xử lý {len(self.wallets)} ví với {len(self.proxies)} proxy")
        print(f"Chạy {self.max_concurrent} ví mỗi batch, delay {self.batch_delay} giây")

        batches = self.chunk_array(self.wallets, self.max_concurrent)
        success_count = 0
        fail_count = 0
        all_results = []

        async with aiohttp.ClientSession() as session:
            for i, batch in enumerate(batches):
                print(f"\nBatch {i+1}/{len(batches)} ({len(batch)} ví):")
                results = await self.process_batch(session, batch, i * self.max_concurrent)
                batch_success = sum(1 for r in results if r["result"]["success"])
                batch_fail = len(results) - batch_success

                success_count += batch_success
                fail_count += batch_fail
                all_results.extend(results)

                print(f"Batch hoàn thành: {batch_success} thành công, {batch_fail} thất bại")

                if i < len(batches) - 1:
                    await asyncio.sleep(self.batch_delay)

        print(f"\nHoàn thành tổng cộng: {success_count} thành công, {fail_count} thất bại")

        errors = [r for r in all_results if not r["result"]["success"]]
        if errors:
            print("\nChi tiết lỗi theo bước:")
            stats = {}
            for e in errors:
                step = e["result"].get("step", "unknown")
                stats[step] = stats.get(step, 0) + 1
            for step, count in stats.items():
                print(f"  {step}: {count} ví")


if __name__ == "__main__":
    bot = BallFunBot()
    asyncio.run(bot.run())
