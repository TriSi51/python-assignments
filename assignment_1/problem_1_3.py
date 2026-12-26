import pandas as pd
import sqlite3
from pathlib import Path

class DataProcessing:
    def __init__(self, csv_file: str = "users.csv", db_name: str = "users.db") -> None:
        self.csv_file = csv_file
        self.db_name = db_name
        self.data = None
        
    def load_csv(self) -> None:
        try:
            self.data = pd.read_csv(self.csv_file)
            print(f"Data loaded successfully from {self.csv_file}.")
        except FileNotFoundError:
            print(f"File {self.csv_file} not found.")
        except pd.errors.EmptyDataError:
            print(f"File {self.csv_file} is empty.")
        except pd.errors.ParserError:
            print(f"Error parsing {self.csv_file}.")
            
    def create_database(self) -> None:
        conn = sqlite3.connect(self.db_name)
        cursor = conn.cursor()

        cursor.execute('''
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT NOT NULL,
                email TEXT UNIQUE NOT NULL,
                age INTEGER,
                city TEXT,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')

        conn.commit()
        conn.close()
        print(f"Database {self.db_name} created successfully.")
    
    def insert_data_into_database(self) -> None:
        if self.data is None:
            print("No data to insert. Please load the CSV file first.")
            return
        
        conn = sqlite3.connect(self.db_name)
        cursor = conn.cursor()
        
        for _, row in self.data.iterrows():
            try:
                cursor.execute('''
                    INSERT OR IGNORE INTO users (name, email, age, city)
                    VALUES (?, ?, ?, ?)
                ''', (row['name'], row['email'], row['age'], row['city']))
            except sqlite3.IntegrityError as e:
                print(f"Error inserting row {row}: {e}")
        
        conn.commit()
        conn.close()
        print("Data inserted into database successfully.")
    
    def display_users(self) -> None:
        conn = sqlite3.connect(self.db_name)
        cursor = conn.cursor()

        cursor.execute('SELECT id, name, email, age, city FROM users ORDER BY name')
        users = cursor.fetchall()
        conn.close()

        if not users:
            print("No users in database.")
            return
        
        for user in users:
            print(f"ID: {user[0]}, Name: {user[1]}, Email: {user[2]}, Age: {user[3]}, City: {user[4]}")
        
if __name__ == "__main__":
    processor = DataProcessing(csv_file="users.csv", db_name="users.db")
    processor.load_csv()
    processor.create_database()
    processor.insert_data_into_database()
    processor.display_users()