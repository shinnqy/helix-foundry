"""Send a local sample through Foundry's documented upload protocol."""
import hashlib
import json
import os
from pathlib import Path
import sys
from urllib.error import HTTPError
from urllib.request import Request, urlopen


def main():
    api, set_id, filename = sys.argv[1:]
    lab = Path(os.environ["LAB"])
    token = (lab / "secrets/site-token").read_text().strip()
    headers = {"Content-Type": "application/json", "Authorization": "Bearer " + token}

    def post(url, body):
        with urlopen(Request(url, data=json.dumps(body).encode(), headers=headers)) as response:
            return json.load(response)

    file = Path(filename)
    data = file.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    created = post(api + "/documents", {
        "name": file.name, "setId": set_id, "sizeBytes": str(len(data)),
        "mediaType": "application/pdf", "sha256": digest, "clientToken": set_id + "-" + digest[:16],
    })
    document = created["document"]["id"]
    (lab / "document-id").write_text(document + "\n")
    if "upload" in created:
        upload = created["upload"]
        with urlopen(Request(upload["url"], method=upload["method"], headers=upload["headers"], data=data)) as response:
            print("PUT", response.status, document)
    try:
        finished = post(f"{api}/documents/{document}:complete", {})
        print(document, finished["document"]["status"])
    except HTTPError as exc:
        message = exc.read().decode()
        if "FOUNDRY_AI_NOT_CONFIGURED" not in message:
            raise RuntimeError(message) from exc
        print(document, "FOUNDRY_AI_NOT_CONFIGURED (pending upload)")


if __name__ == "__main__":
    main()
