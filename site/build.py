"""Builds the website from site/home.html and the documents in docs/.

    python site/build.py OUT      writes OUT/voight/, which is what is published

It needs markdown-it-py, and either Go or the path of a built voight in $VOIGHT,
because the examples on the home page are what `voight demo` really prints.
The build fails if a link, title or address is wrong.
"""
import html, json, os, re, shutil, subprocess, sys
from pathlib import Path
from posixpath import normpath
from markdown_it import MarkdownIt

ROOT = Path(__file__).resolve().parent.parent
SITE = "https://mannansaood.github.io"
BASE = "/voight/"
REPO = "https://github.com/MannanSaood/voight"

# source, address, name in the menu, description for search engines
PAGES = [
    ("docs/problems/kafkatopic-ready-but-config-different.md", "problems/kafkatopic-ready-but-config-different/", "KafkaTopic is Ready, config is not",
     "A Strimzi KafkaTopic says Ready, but Kafka uses another value for retention or another setting. How to check both sides by hand, the causes, and the fix for each."),
    ("docs/problems/clients-fail-after-strimzi-ca-renewal.md", "problems/clients-fail-after-strimzi-ca-renewal/", "Clients fail after a CA renewal",
     "Kafka clients that read the old CA certificate at the start fail TLS after Strimzi renews the cluster CA. How to find which clients are at risk, and how to fix them."),
    ("docs/problems/kafka-acl-not-in-kafkauser.md", "problems/kafka-acl-not-in-kafkauser/", "An ACL that nobody declared",
     "Kafka has an ACL that no Strimzi KafkaUser declares. Why the User Operator has not removed it, how to check by hand, and how to fix it."),
    ("docs/setup.md", "docs/setup/", "Set up read-only access",
     "Give Voight a read-only identity in Kubernetes and Kafka with one script that you read first and run with your own kubectl."),
    ("docs/ci.md", "docs/ci/", "In a pipeline",
     "Run voight check --ci in a pipeline or on a schedule to fail when a Strimzi Kafka cluster differs from what was declared. Exit codes, options and JSON output."),
    ("docs/how-it-works.md", "docs/how-it-works/", "How it works",
     "How Voight compares Strimzi resources with the Kafka brokers, what each class of difference means, and what it never does."),
    ("docs/plan.md", "docs/plan/", "Rehearse an upgrade",
     "Rehearse a Strimzi or Kafka upgrade on a throwaway cluster, and see which steps have no way back."),
    ("docs/restore.md", "docs/restore/", "Test a restore",
     "Run your own Kafka backup and restore scripts on throwaway clusters, and see what did not come back."),
    ("docs/replay.md", "docs/replay/", "Repeat a failure",
     "Turn a Kafka failure on Strimzi into a file that repeats it on a throwaway cluster."),
]
GROUPS = [("Solve a problem", PAGES[:3]), ("Use it", PAGES[3:6]), ("Rehearse", PAGES[6:])]
ADDRESS = {src: BASE + to for src, to, _, _ in PAGES}
ADDRESS |= {"docs/README.md": BASE + "docs/how-it-works/", "README.md": BASE}
ANCHOR = {"try-it-now-without-a-cluster": "try"}

FLOW = """<ol class="flow"><li><b>Read once</b>Kubernetes, the brokers and the listeners</li><li><b>Compare</b>declared with seen</li><li><b>Classify</b>by age and by cause</li><li><b>Report</b>text or JSON</li></ol>"""


def slug(text):
    return re.sub(r"\s", "-", re.sub(r"[^\w\s-]", "", text.lower()).strip())


def text_of(markup):
    markup = re.sub(r"<(script|style)\b.*?</\1>", " ", markup, flags=re.S)
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", markup)).split())


def link(src, href):
    """Where a link in the document src leads on the website."""
    if re.match(r"[a-z]+:|#", href):
        return href
    path, _, anchor = href.partition("#")
    path = normpath(os.path.dirname(src) + "/" + path)
    if not (ROOT / path).exists():
        raise SystemExit(f"{src}: no such file: {href}")
    if path in ADDRESS:
        return ADDRESS[path] + ("#" + ANCHOR.get(anchor, anchor) if anchor else "")
    kind = "tree" if (ROOT / path).is_dir() else "blob"
    return f"{REPO}/{kind}/main/{path}" + ("#" + anchor if anchor else "")


def document(src):
    md = MarkdownIt("commonmark", {"html": False}).enable("table")
    tokens = md.parse((ROOT / src).read_text("utf-8"))
    title = None
    for i, t in enumerate(tokens):
        if t.type == "heading_open":
            words = "".join(c.content for c in tokens[i + 1].children)
            t.attrSet("id", slug(words))
            if t.tag == "h1":
                title = title or words
        for c in t.children or []:
            if c.type == "link_open":
                c.attrSet("href", link(src, c.attrGet("href")))
    body = md.renderer.render(tokens, md.options, {})
    body = re.sub(r'<pre><code class="language-mermaid">.*?</code></pre>', FLOW, body, flags=re.S)
    body = body.replace("<table>", '<div class="scroll"><table>').replace("</table>", "</table></div>")
    return title, body


def page(to, title, description, body, data, kind="website", index=True):
    url = SITE + BASE + to
    e = html.escape
    here = lambda a: ' aria-current="page"' if a == to else ""
    menu = "".join(f'<a href="{BASE}{a}"{here(a)}>{n}</a>' for a, n in (("docs/setup/", "Set up"), ("docs/how-it-works/", "How it works")))
    foot = "".join(f"<div><h2>{g}</h2>" + "".join(f'<a href="{BASE}{p[1]}">{p[2]}</a>' for p in ps) + "</div>" for g, ps in GROUPS)
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{e(title)}</title>
<meta name="description" content="{e(description)}">
{f'<link rel="canonical" href="{url}">' if index else '<meta name="robots" content="noindex">'}
<meta property="og:type" content="{kind}">
<meta property="og:site_name" content="Voight">
<meta property="og:title" content="{e(title)}">
<meta property="og:description" content="{e(description)}">
<meta property="og:url" content="{url}">
<meta property="og:image" content="{SITE}{BASE}social.png">
<meta property="og:image:alt" content="Voight, a read-only drift checker for Strimzi on Kubernetes">
<meta name="twitter:card" content="summary_large_image">
<meta name="color-scheme" content="light dark">
<link rel="icon" href="{BASE}mark.svg" type="image/svg+xml">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Outfit:wght@400;500;600&display=swap">
<link rel="stylesheet" href="{BASE}style.css">
{f'<script type="application/ld+json">{json.dumps(data)}</script>' if data else ''}
</head>
<body>
<a class="skip" href="#main">Skip to the content</a>
<header class="top band"><a class="logo" href="{BASE}" aria-label="Voight, home">{LOGO}</a><nav aria-label="Main"><a href="{BASE}#problems">Problems</a>{menu}<a href="{REPO}">GitHub</a></nav></header>
<main id="main">
{body}
</main>
<footer class="band"><div class="foot">{foot}<div><h2>Project</h2><a href="{REPO}">Source code</a><a href="{REPO}/releases/latest">Downloads</a><a href="{REPO}/issues">Report a problem</a><a href="{REPO}/blob/main/LICENSE">Apache 2.0 licence</a></div></div>
<p>The name comes from the Voight-Kampff test in <i>Blade Runner</i>. This project is not connected to the film, Strimzi or Apache Kafka.</p></footer>
<script src="{BASE}copy.js" defer></script>
</body>
</html>
"""


def demo(name):
    exe = os.environ.get("VOIGHT")
    out = subprocess.run(([exe] if exe else ["go", "run", "."]) + ["demo", name],
                         cwd=ROOT, check=True, capture_output=True, text=True, encoding="utf-8").stdout
    # Without the first line, which the page says once, and the list of demos.
    out = out.split("\n\n", 1)[1].split("\nNot checked:")[0].strip()
    out = html.escape(out, quote=False)
    return re.sub(r"^(  )(Why|Leads to|Do|Evidence)\b", r"\1<b>\2</b>", out, flags=re.M).replace("PROVEN", "<mark>PROVEN</mark>", 1)


def check(out, pages):
    seen, bad = {}, []
    files = {p.relative_to(out).as_posix(): p for p in out.rglob("*") if p.is_file()}
    for to, markup in pages.items():
        for what, found in (("title", re.findall(r"<title>(.*?)</title>", markup)), ("description", re.findall(r'name="description" content="(.*?)"', markup))):
            if len(found) != 1 or found[0] in seen:
                bad.append(f"{to}: {what} is missing or used twice")
            seen[found[0]] = to
        if f'rel="canonical" href="{SITE}{BASE}{to}"' not in markup:
            bad.append(f"{to}: wrong canonical")
        if markup.count("<h1") != 1:
            bad.append(f"{to}: needs one h1")
        if len(text_of(markup.split("<main", 1)[1].split("</main>")[0]).split()) < 150:
            bad.append(f"{to}: too little text")
        ids = re.findall(r'\bid="([^"]+)"', markup)
        if len(ids) != len(set(ids)):
            bad.append(f"{to}: an id is used twice")
        for href in re.findall(r'(?:href|src)="([^"]+)"', markup):
            path, _, anchor = href.partition("#")
            if href.startswith(REPO + "/blob/main/") or href.startswith(REPO + "/tree/main/"):
                if not (ROOT / path.split("/main/", 1)[1]).exists():
                    bad.append(f"{to}: not in the repository: {href}")
            if re.match(r"https?:", href):
                continue
            if path and not path.startswith(BASE):
                bad.append(f"{to}: leaves the site: {href}")
                continue
            target = path[len(BASE):] if path else to
            name = target + "index.html" if target == "" or target.endswith("/") else target
            if name not in files:
                bad.append(f"{to}: broken link: {href}")
            elif anchor and f'id="{anchor}"' not in files[name].read_text("utf-8"):
                bad.append(f"{to}: no such place: {href}")
    if bad:
        raise SystemExit("\n".join(bad))


def main():
    global LOGO
    out = Path(sys.argv[1]).resolve() / BASE.strip("/")
    if out.exists() and not (out / "sitemap.xml").exists():
        raise SystemExit(f"{out} is not an earlier build")
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    LOGO = re.sub("#1B2430", "currentColor", (ROOT / "docs/images/logo-light.svg").read_text("utf-8")).strip()
    for name, src in (("style.css", "site/style.css"), ("copy.js", "site/copy.js"), ("mark.svg", "docs/images/mark.svg"), ("social.png", "docs/images/social.png")):
        shutil.copy(ROOT / src, out / name)

    home = (ROOT / "site/home.html").read_text("utf-8")
    home = re.sub(r"\{\{demo (\S+)\}\}", lambda m: demo(m[1]), home).replace("{{base}}", BASE).replace("{{repo}}", REPO)
    about = "Voight is a read-only command line tool for Apache Kafka on Kubernetes with Strimzi. It finds config drift, undeclared ACLs and clients on an old CA, and explains the cause."
    app = {"@context": "https://schema.org", "@type": "SoftwareApplication", "name": "Voight", "description": about, "url": SITE + BASE,
           "applicationCategory": "DeveloperApplication", "operatingSystem": "Linux, macOS, Windows", "license": "https://www.apache.org/licenses/LICENSE-2.0",
           "downloadUrl": REPO + "/releases/latest", "sameAs": REPO, "offers": {"@type": "Offer", "price": "0", "priceCurrency": "USD"}}
    pages = {"": page("", "Voight: find Kafka config drift on Strimzi, and why", about, home, app)}
    for src, to, _, description in PAGES:
        title, body = document(src)
        side = "".join(f"<h2>{g}</h2>" + "".join(f'<a href="{BASE}{p[1]}"' + (' aria-current="page"' if p[1] == to else "") + f">{p[2]}</a>" for p in ps) for g, ps in GROUPS)
        data = {"@context": "https://schema.org", "@type": "TechArticle", "headline": title, "description": description, "url": SITE + BASE + to}
        pages[to] = page(to, f"{title} · Voight", description,
                         f'<div class="doc band"><article>{body}<p class="edit"><a href="{REPO}/blob/main/{src}">Improve this page on GitHub</a></p></article><nav class="side" aria-label="Documents">{side}</nav></div>', data, "article")
    for to, markup in pages.items():
        (out / to).mkdir(parents=True, exist_ok=True)
        (out / to / "index.html").write_text(markup, "utf-8", newline="\n")
    (out / "404.html").write_text(page("404.html", "Page not found · Voight", "This page does not exist.",
        f'<section class="band lost"><h1>There is no such page</h1><p>You asked for something that is not here. Start from <a href="{BASE}">the home page</a>.</p></section>', None, index=False), "utf-8", newline="\n")
    urls = "".join(f"<url><loc>{SITE}{BASE}{to}</loc></url>\n" for to in pages)
    (out / "sitemap.xml").write_text(f'<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n{urls}</urlset>\n', "utf-8")
    check(out, pages)
    print(f"{len(pages)} pages in {out}")


main()
