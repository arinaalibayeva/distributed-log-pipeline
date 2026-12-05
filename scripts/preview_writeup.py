"""Preview the write-up page (docs/index.md) locally, styled like the Dinky theme.

    python scripts/preview_writeup.py        # opens http://127.0.0.1:8090

Edit docs/index.md in any editor: the page re-renders within a second of
each save. Images go in docs/images/ and are linked as images/name.png, as on
GitHub Pages. The styling is an approximation of Dinky; the real page is built
by GitHub when you push.
"""

import http.server
import re
import sys
import webbrowser
from pathlib import Path

DOCS = Path(__file__).resolve().parent.parent / "docs"
PORT = 8090


def custom_css():
    """docs/assets/css/style.scss without its Jekyll front matter and theme import.

    The rest of that file is plain CSS, so the preview can use it as is.
    Syntax colours only appear on GitHub, which marks code up with Rouge.
    """
    path = DOCS / "assets" / "css" / "style.scss"
    if not path.exists():
        return ""
    text = re.sub(r"^---\n.*?---\n", "", path.read_text(), flags=re.S)
    return re.sub(r'@import\s+"[^"]*";', "", text)


def site_settings():
    """title and description from docs/_config.yml (simple `key: value` lines)."""
    settings = {"title": "", "description": ""}
    config = DOCS / "_config.yml"
    if config.exists():
        for line in config.read_text().splitlines():
            match = re.match(r"(\w+):\s*(.*)", line)
            if match and match[1] in settings:
                settings[match[1]] = match[2].strip().strip("\"'")
    return settings


PAGE = """<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{title} (preview)</title>
<link href="https://fonts.googleapis.com/css2?family=Arvo:wght@400;700&display=swap" rel="stylesheet">
<script src="https://cdnjs.cloudflare.com/ajax/libs/marked/12.0.2/marked.min.js"></script>
<style>
  :root {{ color-scheme: light; }}
  body {{ margin: 0; padding: 50px 16px; background: #f4f4f4 linear-gradient(#fff, #f4f4f4) no-repeat;
         font: 14px/1.5 "Helvetica Neue", Helvetica, Arial, sans-serif; color: #222; }}
  .wrapper {{ max-width: 860px; margin: 0 auto; display: flex; gap: 60px; }}
  header {{ width: 270px; flex: none; }}
  header .sticky {{ position: sticky; top: 50px; }}
  header h1 {{ font: 700 28px/1.2 Arvo, Monaco, serif; margin: 0 0 12px; }}
  header p {{ color: #555; margin: 0 0 20px; }}
  header .button {{ display: block; background: #222 linear-gradient(#444, #222); color: #fff; text-decoration: none;
                    border-radius: 6px; padding: 8px 12px; margin-bottom: 8px; font-weight: 700; text-align: center;
                    box-shadow: 0 1px 2px rgba(0,0,0,.4); }}
  header .note {{ font-size: 12px; color: #888; margin-top: 16px; }}
  section {{ flex: 1; min-width: 0; max-width: 530px; }}
  h1, h2, h3, h4, h5, h6 {{ font-family: Arvo, Monaco, serif; color: #222; line-height: 1.3; margin: 0 0 16px; }}
  section h1 {{ font-size: 30px; }}
  section h2 {{ font-size: 22px; margin-top: 32px; padding-bottom: 6px; border-bottom: 1px solid #ddd; }}
  section h3 {{ font-size: 18px; margin-top: 24px; }}
  p, ul, ol, table, pre, blockquote {{ margin: 0 0 16px; }}
  ul, ol {{ padding-left: 22px; }}
  li {{ margin: 2px 0; }}
  a {{ color: #39c; text-decoration: none; }} a:hover {{ text-decoration: underline; }}
  strong {{ font-weight: 700; color: #222; }}
  blockquote {{ border-left: 3px solid #ddd; padding: 2px 12px; color: #555; font-style: italic; margin-left: 0; }}
  code, pre {{ font-family: Monaco, "Bitstream Vera Sans Mono", "Lucida Console", Terminal, monospace;
               font-size: 12px; color: #222; }}
  code {{ background: #eee; padding: 1px 4px; border-radius: 3px; }}
  pre {{ background: #fff; border: 1px solid #ddd; border-radius: 4px; padding: 10px 12px; overflow-x: auto; }}
  pre code {{ background: none; padding: 0; }}
  table {{ width: 100%; border-collapse: collapse; display: block; overflow-x: auto; }}
  th, td {{ text-align: left; padding: 5px 10px; border-bottom: 1px solid #e5e5e5; vertical-align: top; }}
  th {{ font-weight: 700; color: #444; border-bottom-color: #ccc; }}
  img {{ max-width: 100%; }}
  hr {{ border: 0; height: 1px; background: #ddd; margin: 24px 0; }}
  #status {{ position: fixed; right: 12px; bottom: 12px; background: #222; color: #fff; font-size: 12px;
             padding: 4px 10px; border-radius: 4px; opacity: 0; transition: opacity .3s; }}
  /*custom*/{custom}
  @media (max-width: 760px) {{
    body {{ padding: 24px 16px; }}
    .wrapper {{ display: block; }}
    header {{ width: auto; margin-bottom: 24px; }}
    section {{ max-width: none; }}
  }}
</style>
</head>
<body>
<div class="wrapper">
  <header><div class="sticky">
    <h1>{title}</h1>
    <p>{description}</p>
    <a class="button" href="https://github.com/arinaalibayeva/distributed-log-pipeline">View On GitHub</a>
    <p class="note">Local preview of docs/index.md. It updates when you save. The real page is built by GitHub Pages when you push.</p>
  </div></header>
  <section id="content">Loading…</section>
</div>
<div id="status">updated</div>
<script>
  let last = null;
  async function refresh() {{
    try {{
      const response = await fetch("index.md", {{ cache: "no-store" }});
      const text = await response.text();
      if (text === last) return;
      const first = last === null;
      last = text;
      const body = text.replace(/^---\\n[\\s\\S]*?\\n---\\n/, "");  // Jekyll front matter, if any
      document.getElementById("content").innerHTML = marked.parse(body);
      if (!first) {{
        const status = document.getElementById("status");
        status.style.opacity = 1;
        setTimeout(() => status.style.opacity = 0, 1200);
      }}
    }} catch (error) {{
      document.getElementById("content").textContent = "Can't reach the preview server. Is preview_writeup.py still running?";
    }}
  }}
  refresh();
  setInterval(refresh, 1000);
</script>
</body>
</html>
"""


class Handler(http.server.SimpleHTTPRequestHandler):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, directory=str(DOCS), **kwargs)

    def do_GET(self):
        if self.path in ("/", "/index.html"):
            settings = site_settings()
            body = PAGE.format(title=settings["title"], description=settings["description"],
                               custom="").replace("/*custom*/", custom_css()).encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)
            return
        super().do_GET()

    def end_headers(self):
        self.send_header("Cache-Control", "no-store")
        super().end_headers()

    def log_message(self, *args):
        pass  # the page polls every second; keep the terminal quiet


def main():
    url = f"http://127.0.0.1:{PORT}"
    try:
        server = http.server.ThreadingHTTPServer(("127.0.0.1", PORT), Handler)
    except OSError:
        sys.exit(f"port {PORT} is in use; is the preview already running? Open {url}")
    print(f"previewing docs/index.md at {url} (Ctrl-C to stop)")
    webbrowser.open(url)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
