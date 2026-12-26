import requests
import sqlite3
import json


class BookManager:
    def __init__(self, url: str ="https://fakerapi.it/api/v2/books", db_name: str="books.db") -> None:
        self.url = url
        self.db_name = db_name
        self.books = []

    def __extract_year(self, date_string: str) -> int:
        """
        Extracts the year from a date string in YYYY-MM-DD format.
        Returns 0 if the input is not a valid date string.
        """
        try:
            if not isinstance(date_string, str):
                raise TypeError("Input must be a string")

            if len(date_string) != 10 or date_string[4] != '-' or date_string[7] != '-':
                raise ValueError("Invalid date string format YYYY-MM-DD")

            parts = date_string.split('-')
            if len(parts) != 3:
                raise ValueError("Invalid date format")

            year_str = parts[0]
            if not year_str.isdigit() or len(year_str) != 4:
                raise ValueError("Year must be 4-digit number")
        except (TypeError, ValueError):
            year_str = '0'

        return int(year_str)

    def fetch_books_from_api(self) -> list:
        """Fetch books from the API and keep them in self.books."""
        try:
            response = requests.get(self.url, params={"_quantity": 20, "_seed": 42}, timeout=10)
            response.raise_for_status()

            books_data = response.json()["data"]

            self.books = []
            for book in books_data:
                data = {
                    "title": book.get('title', 'Unknown'),
                    "author": book.get('author', 'Unknown'),
                    "publication_year": self.__extract_year(book.get('published', '0')),
                    "isbn": book.get('isbn'),
                }
                self.books.append(data)

            print(f"Fetched {len(self.books)} books from API")
            return self.books

        except (json.JSONDecodeError, ValueError) as e:
            print(f"Error decoding JSON response: {e}")
            return []

        except requests.exceptions.RequestException as e:
            print(f"Error fetching data from API: {e}")
            return []

        except (KeyError, TypeError) as e:
            print(f"Unexpected response format: {e}")
            return []

    def create_database(self) -> None:
        conn = sqlite3.connect(self.db_name)
        cursor = conn.cursor()

        cursor.execute('''
            CREATE TABLE IF NOT EXISTS books (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                title TEXT NOT NULL,
                author TEXT NOT NULL,
                publication_year INTEGER,
                isbn TEXT UNIQUE,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')

        conn.commit()
        conn.close()
        print("Database created successfully")

    def store_books_in_database(self) -> None:
        if not self.books:
            print("No books to save")
            return

        conn = sqlite3.connect(self.db_name)
        cursor = conn.cursor()
        for b in self.books:
            try:
                cursor.execute(
                    '''
                    INSERT OR IGNORE INTO books (title, author, publication_year, isbn)
                    VALUES (?, ?, ?, ?)
                    ''',
                    (b['title'], b['author'], b['publication_year'], b['isbn'])
                )
            except sqlite3.IntegrityError as e:
                print(f"Error inserting book {b['title']}: {e}")
        conn.commit()
        conn.close()
        print(f"{len(self.books)} books saved")

    def display_books(self) -> None:
        conn = sqlite3.connect(self.db_name)
        cursor = conn.cursor()

        cursor.execute('SELECT id, title, author, publication_year, isbn FROM books ORDER BY title')
        books = cursor.fetchall()
        conn.close()

        if not books:
            print("no books in database")
            return

        print("\n" + "=" * 80)
        print("BOOKS IN DATABASE")
        print("=" * 80)

        for book in books:
            print(f"ID: {book[0]}")
            print(f"Title: {book[1]}")
            print(f"Author(s): {book[2]}")
            print(f"Publication Year: {book[3]}")
            print(f"ISBN: {book[4] if book[4] else 'N/A'}")
            print("-" * 40)

    def display_books_summary(self) -> None:
        """Display a summary of books in the database"""
        conn = sqlite3.connect(self.db_name)
        cursor = conn.cursor()

        cursor.execute('SELECT COUNT(*) FROM books')
        total_books = cursor.fetchone()[0]

        cursor.execute('SELECT COUNT(DISTINCT author) FROM books')
        total_authors = cursor.fetchone()[0]

        conn.close()

        print("\nSummary:")
        print(f"Total Books: {total_books}")
        print(f"Total Authors: {total_authors}")


if __name__ == "__main__":
    URL = "https://fakerapi.it/api/v2/books"
    book_manager = BookManager(url=URL)

    book_manager.create_database()
    book_manager.fetch_books_from_api()
    book_manager.store_books_in_database()
    book_manager.display_books()
    book_manager.display_books_summary()
