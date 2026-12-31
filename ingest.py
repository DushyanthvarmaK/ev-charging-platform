
import json
import os
from pathlib import Path

import requests
from dotenv import load_dotenv

# 1. Read the private API token
load_dotenv()
token = os.getenv("ACN_API_TOKEN")

if not token:
    raise RuntimeError("Missing ACN_API_TOKEN in .env")

# 2. Define the external API endpoint
url = "https://ev.caltech.edu/api/v1/sessions/caltech"

# 3. Request and store the first three pages of charging sessions
sessions = []
output_dir = Path("data/raw")
output_dir.mkdir(parents=True, exist_ok=True)

for page in range(1, 4):
    response = requests.get(
        url,
        params={"page": page},
        auth=(token, ""),  # Basic Auth: token as username
        timeout=30,
    )

    # Raise an error for failed HTTP requests
    response.raise_for_status()

    # 4. Convert the JSON response to Python data
    data = response.json()
    page_sessions = data.get("_items", [])
    sessions.extend(page_sessions)

    # 5. Store each raw response locally
    output = output_dir / f"caltech_page{page}.json"
    output.write_text(
        json.dumps(data, indent=2),
        encoding="utf-8",
    )

    # 6. Display what we received
    print(f"HTTP status (page {page}):", response.status_code)
    print(f"Sessions received (page {page}):", len(page_sessions))
    print("Pagination:", data.get("_meta"))
    print("Saved to:", output)

print("Total sessions received:", len(sessions))

if sessions:
    print("Fields in first record:")
    print(list(sessions[0].keys()))
