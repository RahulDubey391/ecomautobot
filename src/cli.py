import argparse
import json
import sys
from pathlib import Path
from .auto_pipeline import (
    publish_bluesky_post_for_slug,
    publish_devto_post_for_slug,
    publish_linkedin_post_for_slug,
    publish_product_by_slug,
    publish_x_post_for_slug,
    run_autonomous_cycle,
)
from .bluesky_client import BlueskyAPIError
from .config import is_auto_publish_enabled, ENV_PATH
from .devto_client import DevToAPIError
from .gemini_generator import GeminiGeneratorError
from .gumroad_client import GumroadAPIError, GumroadClient
from .linkedin_client import LinkedInAPIError, LinkedInClient
from .product_builder import ProductBuilder
from .trend_scanner import TrendScanner
from .x_client import XAPIError


def cmd_verify(_args: argparse.Namespace) -> None:
    client = GumroadClient()
    user = client.verify_user()
    print(json.dumps({"status": "authenticated", "user": user}, indent=2))


def cmd_oauth_url(_args: argparse.Namespace) -> None:
    url = GumroadClient.build_oauth_authorize_url()
    print(json.dumps({"oauth_authorize_url": url}, indent=2))


def cmd_exchange_code(args: argparse.Namespace) -> None:
    payload = GumroadClient.exchange_oauth_code(args.code)
    token = payload["access_token"]
    env_text = ENV_PATH.read_text(encoding="utf-8") if ENV_PATH.exists() else ""
    if "GUMROAD_ACCESS_TOKEN=" in env_text:
        lines = [
            f"GUMROAD_ACCESS_TOKEN={token}" if l.startswith("GUMROAD_ACCESS_TOKEN=") else l
            for l in env_text.splitlines()
        ]
        ENV_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")
    else:
        with open(ENV_PATH, "a", encoding="utf-8") as f:
            f.write(f"\nGUMROAD_ACCESS_TOKEN={token}\n")
    print(json.dumps({"status": "token_saved_to_env"}, indent=2))


def cmd_list_products(_args: argparse.Namespace) -> None:
    client = GumroadClient()
    products = client.list_products()
    summary = [
        {
            "id": p.get("id"),
            "name": p.get("name"),
            "price_cents": p.get("price"),
            "published": p.get("published"),
            "short_url": p.get("short_url"),
            "thumbnail_url": p.get("thumbnail_url"),
            "preview_url": p.get("preview_url"),
            "tags": p.get("tags", []),
            "file_info": p.get("file_info"),
            "sales_count": p.get("sales_count"),
        }
        for p in products
    ]
    print(json.dumps({"count": len(summary), "products": summary}, indent=2))


def cmd_scan_trends(args: argparse.Namespace) -> None:
    scanner = TrendScanner()
    report = scanner.scan_category(args.category)
    print(json.dumps(report, indent=2))


def cmd_scaffold(args: argparse.Namespace) -> None:
    builder = ProductBuilder()
    tags = [t.strip() for t in args.tags.split(",") if t.strip()] if args.tags else None
    prod_dir = builder.scaffold_product(
        slug=args.slug,
        name=args.name,
        price_cents=args.price,
        native_type=args.type,
        summary=args.summary or "",
        tags=tags,
    )
    print(json.dumps({"status": "scaffolded", "product_dir": str(prod_dir)}, indent=2))


def cmd_build(args: argparse.Namespace) -> None:
    builder = ProductBuilder()
    result = builder.build_product(args.slug)
    print(json.dumps({"status": "built", **result}, indent=2))


def cmd_publish(args: argparse.Namespace) -> None:
    should_publish = args.live or is_auto_publish_enabled()
    result = publish_product_by_slug(
        slug=args.slug,
        live=should_publish,
        publish_devto=not args.skip_devto,
        publish_x=not args.skip_x,
        publish_bluesky=not args.skip_bluesky,
        publish_linkedin=not args.skip_linkedin,
    )
    print(json.dumps(result, indent=2))


def cmd_publish_devto(args: argparse.Namespace) -> None:
    result = publish_devto_post_for_slug(slug=args.slug, live=not args.draft)
    print(json.dumps(result, indent=2))


def cmd_publish_x(args: argparse.Namespace) -> None:
    result = publish_x_post_for_slug(slug=args.slug, live=not args.dry_run)
    print(json.dumps(result, indent=2))


def cmd_publish_bluesky(args: argparse.Namespace) -> None:
    result = publish_bluesky_post_for_slug(slug=args.slug, live=not args.dry_run)
    print(json.dumps(result, indent=2))


def cmd_publish_linkedin(args: argparse.Namespace) -> None:
    result = publish_linkedin_post_for_slug(slug=args.slug, live=not args.dry_run)
    print(json.dumps(result, indent=2))


def cmd_linkedin_oauth_url(_args: argparse.Namespace) -> None:
    print(json.dumps({"linkedin_oauth_authorize_url": LinkedInClient.build_oauth_authorize_url()}, indent=2))


def cmd_linkedin_exchange_code(args: argparse.Namespace) -> None:
    payload = LinkedInClient.exchange_oauth_code(args.code)
    token = payload["access_token"]
    from .config import BASE_DIR
    creds_path = BASE_DIR / "CREDS.txt"
    if creds_path.exists():
        txt = creds_path.read_text(encoding="utf-8")
        if "LINKEDIN_ACCESS_TOKEN=" in txt:
            lines = [
                f"LINKEDIN_ACCESS_TOKEN={token}" if l.startswith("LINKEDIN_ACCESS_TOKEN=") else l
                for l in txt.splitlines()
            ]
            creds_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        else:
            with open(creds_path, "a", encoding="utf-8") as f:
                f.write(f"LINKEDIN_ACCESS_TOKEN={token}\n")
    print(json.dumps({"status": "linkedin_token_saved_to_creds", "expires_in": payload.get("expires_in")}, indent=2))


def cmd_auto_run(args: argparse.Namespace) -> None:
    should_publish = args.live or is_auto_publish_enabled()
    categories = [c.strip() for c in args.categories.split(",") if c.strip()] if args.categories else None
    result = run_autonomous_cycle(
        count=args.count,
        live=should_publish,
        categories=categories,
        publish_devto=not args.skip_devto,
        publish_x=not args.skip_x,
        publish_bluesky=not args.skip_bluesky,
        publish_linkedin=not args.skip_linkedin,
    )
    print(json.dumps(result, indent=2))


def main() -> None:
    parser = argparse.ArgumentParser(description="Gumroad Content Agent CLI")
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("verify", help="Verify Gumroad API token and print account details")
    sub.add_parser("oauth-url", help="Generate OAuth authorization URL from CREDS.txt Application ID")

    p_ex = sub.add_parser("exchange-code", help="Exchange OAuth redirect code for an access token")
    p_ex.add_argument("--code", required=True, help="Authorization code from redirect URL")

    sub.add_parser("list-products", help="List all products in your Gumroad account")

    p_scan = sub.add_parser("scan-trends", help="Scan Gumroad Discover category for trending products")
    p_scan.add_argument("--category", default="software", help="Category key (software, business, design, education)")

    p_scaffold = sub.add_parser("scaffold", help="Scaffold a new digital product directory")
    p_scaffold.add_argument("--slug", required=True, help="URL-friendly product slug")
    p_scaffold.add_argument("--name", required=True, help="Product display title")
    p_scaffold.add_argument("--price", type=int, default=1200, help="Price in cents (e.g. 1200 = $12.00, 0 = Free/PWYW)")
    p_scaffold.add_argument("--type", default="digital", choices=["digital", "ebook", "course", "bundle", "membership"])
    p_scaffold.add_argument("--summary", default="", help="Short summary shown under product price")
    p_scaffold.add_argument("--tags", default="", help="Comma-separated list of discovery tags")

    p_build = sub.add_parser("build", help="Compile product deliverables, HTML descriptions, and release ZIP")
    p_build.add_argument("--slug", required=True, help="Product slug inside products/")

    p_pub = sub.add_parser("publish", help="Sync and publish a built product to Gumroad")
    p_pub.add_argument("--slug", required=True, help="Product slug inside products/")
    p_pub.add_argument("--live", action="store_true", help="Publish live immediately instead of keeping as draft")
    p_pub.add_argument("--skip-devto", action="store_true", help="Skip Dev.to article publishing")
    p_pub.add_argument("--skip-x", action="store_true", help="Skip X (Twitter) post publishing")
    p_pub.add_argument("--skip-bluesky", action="store_true", help="Skip Bluesky post publishing")
    p_pub.add_argument("--skip-linkedin", action="store_true", help="Skip LinkedIn post publishing")

    p_devto = sub.add_parser("publish-devto", help="Generate and publish a Dev.to article for a product")
    p_devto.add_argument("--slug", required=True, help="Product slug inside products/")
    p_devto.add_argument("--draft", action="store_true", help="Save as draft on Dev.to instead of publishing live")

    p_x = sub.add_parser("publish-x", help="Generate and publish an X (Twitter) post for a product")
    p_x.add_argument("--slug", required=True, help="Product slug inside products/")
    p_x.add_argument("--dry-run", action="store_true", help="Generate dist/x_post.txt without posting to X")

    p_bsky = sub.add_parser("publish-bluesky", help="Generate and publish a Bluesky post for a product")
    p_bsky.add_argument("--slug", required=True, help="Product slug inside products/")
    p_bsky.add_argument("--dry-run", action="store_true", help="Generate dist/bluesky_post.txt without posting")

    p_li = sub.add_parser("publish-linkedin", help="Generate and publish a LinkedIn post for a product")
    p_li.add_argument("--slug", required=True, help="Product slug inside products/")
    p_li.add_argument("--dry-run", action="store_true", help="Generate dist/linkedin_post.txt without posting")

    sub.add_parser("linkedin-oauth-url", help="Generate LinkedIn OAuth 2.0 authorization URL")
    p_li_ex = sub.add_parser("linkedin-exchange-code", help="Exchange LinkedIn OAuth code for a 60-day access token")
    p_li_ex.add_argument("--code", required=True, help="Authorization code from LinkedIn redirect URL")

    p_auto = sub.add_parser(
        "auto-run",
        help="Autonomous end-to-end run: scan trends -> Gemini ideate & author -> render cover/thumbnail -> publish",
    )
    p_auto.add_argument("--count", type=int, default=1, help="Number of new trending products to create & publish")
    p_auto.add_argument("--categories", default="", help="Optional comma-separated categories to scan")
    p_auto.add_argument("--live", action="store_true", help="Publish live immediately on Gumroad")
    p_auto.add_argument("--skip-devto", action="store_true", help="Skip Dev.to article publishing")
    p_auto.add_argument("--skip-x", action="store_true", help="Skip X (Twitter) post publishing")
    p_auto.add_argument("--skip-bluesky", action="store_true", help="Skip Bluesky post publishing")
    p_auto.add_argument("--skip-linkedin", action="store_true", help="Skip LinkedIn post publishing")

    args = parser.parse_args()
    try:
        if args.command == "verify":
            cmd_verify(args)
        elif args.command == "oauth-url":
            cmd_oauth_url(args)
        elif args.command == "exchange-code":
            cmd_exchange_code(args)
        elif args.command == "list-products":
            cmd_list_products(args)
        elif args.command == "scan-trends":
            cmd_scan_trends(args)
        elif args.command == "scaffold":
            cmd_scaffold(args)
        elif args.command == "build":
            cmd_build(args)
        elif args.command == "publish":
            cmd_publish(args)
        elif args.command == "publish-devto":
            cmd_publish_devto(args)
        elif args.command == "publish-x":
            cmd_publish_x(args)
        elif args.command == "publish-bluesky":
            cmd_publish_bluesky(args)
        elif args.command == "publish-linkedin":
            cmd_publish_linkedin(args)
        elif args.command == "linkedin-oauth-url":
            cmd_linkedin_oauth_url(args)
        elif args.command == "linkedin-exchange-code":
            cmd_linkedin_exchange_code(args)
        elif args.command == "auto-run":
            cmd_auto_run(args)
    except (GumroadAPIError, GeminiGeneratorError, DevToAPIError, XAPIError, BlueskyAPIError, LinkedInAPIError) as exc:
        print(json.dumps({"status": "error", "message": str(exc)}, indent=2), file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
