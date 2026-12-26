import requests
import matplotlib.pyplot as plt
import pandas as pd

class DataManager:
    def __init__(self, url = "https://raw.githubusercontent.com/rashida048/Datasets/master/StudentsPerformance.csv") -> None:
        self.url = url
        self.data = None
        self.output_file = "StudentsPerformance.csv"
    
    def fetch_data(self) -> None:
        
        try:
            response = requests.get(self.url)
            with open(self.output_file, "wb") as file:
                file.write(response.content)

        except requests.RequestException as e:
            print(f"Error fetching data: {e}")
    
    
    def load_data(self) -> None:
        try:
            self.data = pd.read_csv(self.output_file)

            print("Data loaded successfully.")
            print(self.data.head())
            
        except FileNotFoundError:
            print(f"File {self.output_file} not found. Please fetch the data first.")
            
    def __average_score(self, scores: pd.Series) -> float:
        if len(scores) == 0:
            return 0
        return scores.mean()
    
    def bar_chart(self) -> None:
        if self.data is None:
            print("Data not loaded. Please load the data first.")
            return
        
        avg_math_score = self.__average_score(self.data['math score'])
        avg_reading_score = self.__average_score(self.data['reading score'])
        avg_writing_score = self.__average_score(self.data['writing score'])
        
        subjects = ['Math', 'Reading', 'Writing']
        avg_scores = [avg_math_score, avg_reading_score, avg_writing_score]
        
        plt.bar(subjects, avg_scores, color=['blue', 'green', 'orange'])
        plt.title('Average Scores by Subject')
        plt.xlabel('Subject')
        plt.ylabel('Average Score')
        plt.ylim(0, 100)
        plt.show()
        
        
if __name__ == "__main__":
    url = "https://raw.githubusercontent.com/rashida048/Datasets/master/StudentsPerformance.csv"
    data_manager = DataManager(url = url)
    data_manager.fetch_data()
    data_manager.load_data()
    data_manager.bar_chart()
    
    