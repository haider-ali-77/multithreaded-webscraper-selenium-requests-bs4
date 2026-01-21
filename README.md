# Multi-Threaded Web Scraper

A **multi-threaded web scraping tool** that crawls websites up to a depth of 10 URLs, extracts data, and saves the results in a CSV file. The core pipeline is implemented in `crawler.py`.

---

## Features
- Multi-threaded scraping for faster performance  
- Supports crawling up to 10 levels deep  
- Filter by file extensions  
- Saves results in a CSV file  
- Modular design using the `DataCrawler` class  

---

## Installation

1. Clone this repository:

```bash
git clone https://github.com/yourusername/your-repo.git
cd your-repo
pip install -r requirements.txt
from crawler import DataCrawler

# Initialize the crawler
crawler = DataCrawler(
    main_folder="data",                   # Folder to save results
    extensions=[".html", ".pdf"],         # File types to target
    websites=["https://example.com"],     # Starting URLs
    html_crawl_depth=10,                  # Crawl depth (max 10)
    result_csv_path="output/results.csv", # CSV file path
    extensions_dict={"pdf": ".pdf"}       # Mapping of extensions
)

# Start crawling
crawler.run()
