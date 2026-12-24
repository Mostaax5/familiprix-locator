"""Create a one-use owner shortcut outside the repository, using a private DB connection."""
import argparse
from pathlib import Path
from urllib.parse import urlsplit

from database import connect_db
from security import issue_owner_link


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('login')
    parser.add_argument('origin')
    parser.add_argument('shortcut', type=Path)
    args = parser.parse_args()
    origin = urlsplit(args.origin)
    if (origin.scheme != 'https' or not origin.hostname or origin.username or origin.password
            or origin.path not in ('', '/') or origin.query or origin.fragment):
        parser.error('Expected HTTPS site origin')
    dest = args.shortcut.resolve()
    if dest.suffix.lower() != '.url' or dest.is_relative_to(Path(__file__).resolve().parent):
        parser.error('Choose a private .url file outside this repository')
    db = connect_db()
    try:
        token = issue_owner_link(db, args.login)
        with dest.open('x', encoding='ascii') as shortcut:
            shortcut.write(f'[InternetShortcut]\nURL=https://{origin.netloc}/operations#owner={token}\n')
        db.commit()
    finally:
        db.close()


if __name__ == '__main__':
    main()
