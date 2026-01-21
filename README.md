Multi-Threaded Web Scraper

This project is a multi-threaded web scraping pipeline that crawls websites, scrolls pages dynamically, and extracts URLs up to a specified depth (maximum recommended depth: 10).

The core pipeline is implemented in crawler.py using the DataCrawler class.

Features

🚀 Multi-threaded crawling for faster scraping

🔁 Recursive URL crawling up to configurable depth

📜 Auto-scrolling for dynamic web pages

📁 Extension-based filtering (HTML, PDF, etc.)

📊 CSV output for structured results

Project Structure
.
├── crawler.py            # Main crawler pipeline
├── requirements.txt      # Python dependencies
├── README.md             # Documentation
└── output/
    └── results.csv       # Generated crawling results

Requirements

Python 3.8 or higher

pip

Internet connection

Installation

Install dependencies

pip install -r requirements.txt

Usage

The crawler is executed using the DataCrawler class located in crawler.py.

DataCrawler Class
class DataCrawler:
    def __init__(
        self,
        main_folder,
        extensions,
        websites,
        html_crawl_depth,
        result_csv_path,
        extensions_dict,
    ):
        ...

Parameters Explanation
Parameter	Type	Description
main_folder	str	Root folder to store crawled data
extensions	list	File extensions to crawl (e.g. [".html", ".pdf"])
websites	list	Starting URLs for crawling
html_crawl_depth	int	Maximum crawl depth (recommended ≤ 10)
result_csv_path	str	Path to output CSV file
extensions_dict	dict	Mapping of extensions to folder/category names
Example Usage
from crawler import DataCrawler

crawler = DataCrawler(
    main_folder="data",
    extensions=[".html", ".pdf"],
    websites=[
        "https://example.com",
        "https://sample-site.com"
    ],
    html_crawl_depth=10,
    result_csv_path="output/results.csv",
    extensions_dict={
        ".html": "html_pages",
        ".pdf": "pdf_files"
    }
)

crawler.run()

How It Works

Starts crawling from provided websites

Scrolls pages to load dynamic content

Extracts links matching specified extensions

Crawls URLs recursively up to the given depth

Uses multiple threads to improve performance

Saves extracted results into a CSV file

Output

All crawled URLs and metadata are saved to the CSV file defined by result_csv_path

Folder structure is automatically created under main_folder

Notes

⚠️ Do not exceed crawl depth 10 to avoid performance issues

⚠️ Always check robots.txt before scraping

⚠️ Some websites may block automated requests

Disclaimer

This tool is intended for educational and internal use only.
The author is not responsible for misuse or violation of website terms.

Author
Haider Ali
