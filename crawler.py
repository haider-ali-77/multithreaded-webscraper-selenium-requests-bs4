import asyncio
import time
import requests
import logging
import os
import re
import csv
import gspread
from bs4 import BeautifulSoup
from concurrent.futures.thread import ThreadPoolExecutor
from datetime import date, datetime
from google.cloud import storage
from google.oauth2.service_account import Credentials
from google.api_core.exceptions import (
    Forbidden,
    InternalServerError,
    ServiceUnavailable,
)
from gspread_dataframe import get_as_dataframe
from pathlib import Path
from threading import Lock

import numpy as np
import pandas as pd
from enum import Enum

from urllib.parse import urlparse, urljoin
from urllib.request import urlopen
import urllib.request as urllib2

# from app.configs.constants import BUCKET_NAME, BUCKET_FOLDER_NAME
import setup_logging
# from app.core.schemas.enums import APIConfigs, LinksFileName, ExcelSheetIds


setup_logging()
logging = logging.getLogger(__name__)

mutex = Lock()


def link_to_filename(url):
    """
    Get filename for the given url
    Args:
        url (str): Url to replace.
    Return:
        name (str): Name to save doc file with
    """
    if url.startswith("http://"):
        name = url.replace("http://", "")
        name = name.replace("/", "_")

    elif url.startswith("https://"):
        name = url.replace("https://", "")
        name = name.replace("/", "_")

    return name


class APIConfigs(Enum):
    path_to_api_key_json = path + "/revolve.json"
    path_to_storage_json = path + "/fyi_compliance.json"
    email_account_of_gdrive = ""
    api_key_client_email = ""

    def __call__(self):
        return self.value


class LinksFileName(Enum):
    primary_links = "all_links.csv"
    crawled_primary_links = "complete_crawled.csv"
    monthly_spread_sheet_record = "monthly_record.csv"
    file_id_record = "file_id.csv"
    annotated_xlsx = "state_library_ann.xlsx"
    crawl_histroy = "crawl_history.csv"

    def __call__(self):
        return self.value
    
class ExcelSheetIds(Enum):
    primary_links_sheet_id = ""
    annotation_links_sheet_id = ""
    history_sheet_id = [

    ]

    def __call__(self):
        return self.value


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
        """
        Get the path of excel file containing links to download documents
        recursively crawl given links till given depth and download documents
        from same domain. Save these document according to their state folder.
        if link failed then log the error and save the link to csv file
        Args:
            main_folder (str): Directory to save documents.save_failed_html_links
            extensions (List): Download documents with extensions mentioned in the list.
            websites (List): Links to crawl can have extensions mentioned in the list.
            html_crawl_depth (int): Crawl the links till mentioned depth.
            result_csv_path (str): Path to save excel file
        """
        self.documents_directory = main_folder
        self.extensions = extensions
        self.websites = websites
        self.record_csv = result_csv_path
        self.extensions_dict = extensions_dict

        self.html_crawl_depth = html_crawl_depth

        columns_docs_links = ["state", "primary_link", "name", "url", "date", "time"]
        success_columns_docs_links = [
            "state",
            "primary_link",
            "name",
            "url",
            "date",
            "time",
            "modified_date",
        ]
        columns_html_links = ["state", "primary_link", "url", "date", "time"]

        self.success_download_links_df = pd.DataFrame(
            columns=success_columns_docs_links
        )

        self.error_doc_df = pd.DataFrame(columns=columns_docs_links)

        self.success_html_df = pd.DataFrame(columns=columns_html_links)

        self.failed_html_df = pd.DataFrame(columns=columns_html_links)

    def remove_special_characters(self, string):
        """
        Takes a string and removes special characters form it
        Args:
            string (str): A string containing special characters.
        Returns:
            string (str): String after removing special characters.
        """
        string = string.replace("[^a-zA-Z0-9]", "")
        return string

    def get_upload_datetime(self, url):
        """
        Takes a url and get datetime details from metadata of url
        Args:
            url (str): A string containing url.
        Returns:
            datetime (str): datetime of input url.
        """
        info = urllib2.urlopen(url).info()
        datetime = re.search("Last-Modified: (.+)", str(info))
        if datetime:
            return datetime.groups()[0]
        else:
            return ""

    def download_file_from_link(self, link, path, sheet_name, name, primary_link):
        """
        Download the document from the link and
        save to the path if successful
        Args:
            link (str): Link to download document.
            path (str): Path to save document.
            sheet_name (str): Sheet name represents the state
            name (str): Name of the file
            primary_link (str): Main link which is crawled in depth

        Returns:
            Response of the download if successful
        """

        today = date.today()
        current_date = today.strftime("%d/%m/%Y")

        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")

        try:
            response = requests.get(link.strip(), stream=True)
            with open(path, "wb") as fd:
                for chunk in response.iter_content(chunk_size=8192):
                    fd.write(chunk)

        except Exception as e:
            mutex.acquire()
            logging.error("An exception occurs in downloading file! %s", e)

            crawl_data_info = [
                sheet_name,
                primary_link,
                name,
                link,
                current_date,
                current_time,
            ]
            df_length = self.error_doc_df.shape[0]
            self.error_doc_df.loc[df_length] = crawl_data_info
            mutex.release()
            return "failed"

        if os.path.isfile(path):  # if file is successfully downloaded
            try:
                mutex.acquire()
                if name in self.success_download_links_df["name"].tolist():
                    logging.info("Name already present in Dataframe")
                else:
                    source_date = self.get_upload_datetime(link.strip())
                    crawl_data_info = [
                        sheet_name,
                        primary_link,
                        name,
                        link,
                        current_date,
                        current_time,
                        source_date,
                    ]
                    df_length = self.success_download_links_df.shape[0]

                    self.success_download_links_df.loc[df_length] = crawl_data_info

            except Exception as e:
                logging.error("An exception occured in saving doc links! %s", e)

            finally:
                mutex.release()

        else:

            try:
                mutex.acquire()

                crawl_data_info = [
                    sheet_name,
                    primary_link,
                    name,
                    link,
                    current_date,
                    current_time,
                ]
                df_length = self.error_doc_df.shape[0]
                self.error_doc_df.loc[df_length] = crawl_data_info

            except Exception as e:
                logging.error("An exception occured in saving failed doc links! %s", e)

            finally:
                mutex.release()

        return "successful"

    def is_absolute(self, url):
        """
        Checks if given url has absolute path or relative path
        Args:
            url (str): Url to check path type.
        Returns:
            Bool: True if path is absolute and false if it is relative
        """
        return bool(urlparse(url).netloc)

    def check_same_domain(self, url, child_url):
        """
        Checks if given urls have same domain name
        Args:
            url (str): Main url.
            child_url (str): Child url crawled from main.
        Returns:
            Bool: True if both urls have same domain name otherwise false
        """
        search_domain = urlparse(url).hostname

        if search_domain in child_url:
            return True
        else:
            return False

    def recurse_html_links(self, url, depth, sheet_name, primary_link):
        """
        Recursively crawl all the links till given depth
        if the link is of a document then download the document
        if the link is of html page the crawl the page
        Args:
            url (str): Url to crawl.
            depth (int): Depth till we have to crawl the link.
            sheet_name (str): Name of the excel sheet from where link is taken
            primary_link (str): Main link which is crawled in depth
        """
        today = date.today()
        current_date = today.strftime("%d/%m/%Y")

        now = datetime.now()
        current_time = now.strftime("%H:%M:%S")

        if depth == 0:
            return

        url = url.replace(" ", "")

        try:
            r = requests.get(url)
            content_type = r.headers.get("content-type")

        except Exception as e:
            logging.error("request exception! %s", e)
            return

        if content_type is None:
            return

        try:
            name = url.split("/")[-1]
            name, ext = os.path.splitext(name)

            name = link_to_filename(url)
            name = self.remove_special_characters(name)
            name = name.replace(ext, "")

        except Exception as e:

            logging.error("path exception! %s", e)
            return

        if content_type in self.extensions_dict:
            if content_type == "text/html":
                try:
                    page = urlopen(url)
                    html = page.read()
                    soup = BeautifulSoup(html, "html.parser")

                    mutex.acquire()
                    crawl_data_info = [
                        sheet_name,
                        primary_link,
                        url,
                        current_date,
                        current_time,
                    ]
                    df_length = self.success_html_df.shape[0]
                    self.success_html_df.loc[df_length] = crawl_data_info
                except ValueError as e:
                    logging.error(" Error while writing successful html links", e)

                except Exception as e:
                    logging.error(" Error! %s", e)

                    mutex.acquire()

                    crawl_data_info = [
                        sheet_name,
                        primary_link,
                        url,
                        current_date,
                        current_time,
                    ]
                    df_length = self.failed_html_df.shape[0]
                    self.failed_html_df.loc[df_length] = crawl_data_info

                    return

                finally:
                    mutex.release()
                for link in soup.find_all("a"):

                    if not self.is_absolute(link.get("href")):
                        link = urljoin(url, link.get("href"))
                    else:
                        link = link.get("href")

                    if self.check_same_domain(url, link):
                        self.recurse_html_links(
                            link, depth - 1, sheet_name, primary_link
                        )

            else:
                try:
                    ext = self.extensions_dict[content_type]
                    path = f"{self.documents_directory}/{sheet_name}/{name}.{ext}"
                    name = name + "." + ext
                    self.download_file_from_link(
                        url, path, sheet_name, name, primary_link
                    )

                except Exception as e:
                    logging.error("link exception! %s", e)
                    return

    ###

    ###

    def list_to_list_of_lists(self, lst):
        """
        Converts a list into list of lists
        Args:
            lst (List): List containing multiple items.
        Returns:
            List of lists
        """
        return [[el] for el in lst]

    def get_data_to_sync(self):
        """
        Gets dataframe which has to sync with cloud file, convert each column
        into list and return lists
        Returns:
            state_list (List): List containing state names
            name_list (List): List containing docs names
            url_list (List): List containing urls names
            date_list (List): List containing date of download links
        """
        sync_df = self.success_download_links_df.copy()
        sync_df = sync_df.fillna("")

        state_list = sync_df["state"].tolist()
        name_list = sync_df["name"].tolist()
        url_list = sync_df["url"].tolist()
        date_list = sync_df["date"].tolist()
        date_modified_list = sync_df["modified_date"].tolist()

        state_list = self.list_to_list_of_lists(state_list)
        name_list = self.list_to_list_of_lists(name_list)
        url_list = self.list_to_list_of_lists(url_list)
        date_list = self.list_to_list_of_lists(date_list)
        date_modified_list = self.list_to_list_of_lists(date_modified_list)

        return state_list, name_list, url_list, date_list, date_modified_list

    def read_data_from_excel_files_into_dataframes(self, file_names):
        """
        Reads the records of downloaded docs, failed docs, crawled links,
        failed links from excels files into dataframes
        Args:
            file_names (List): List containing names of excel files.
        """
        path_record_csv = self.record_csv
        xlsx_file_names = file_names
        extn = "xlsx"

        file_path_1 = f"{path_record_csv}/{xlsx_file_names[0]}.{extn}"
        file_path_2 = f"{path_record_csv}/{xlsx_file_names[1]}.{extn}"
        file_path_3 = f"{path_record_csv}/{xlsx_file_names[2]}.{extn}"
        file_path_4 = f"{path_record_csv}/{xlsx_file_names[3]}.{extn}"

        if os.path.isfile(file_path_1):

            logging.info(f"path to df { file_path_1}")
            self.success_download_links_df = pd.read_excel(
                file_path_1, skiprows=0, engine="openpyxl"
            )
        else:

            states, url = self.get_columns(ExcelSheetIds.annotation_links_sheet_id())
            if len(states) > 0 and len(url) > 0:
                self.success_download_links_df["state"] = states
                self.success_download_links_df["url"] = url

            else:
                logging.info(f"{file_path_1} file not found")

        if os.path.isfile(file_path_2):

            logging.info(f"path to df {file_path_2}")
            self.error_doc_df = pd.read_excel(
                file_path_2, skiprows=0, engine="openpyxl"
            )
        else:
            logging.info(f"{file_path_2} file not found")

        if os.path.isfile(file_path_3):

            logging.info(f"path to df {file_path_3}")
            self.success_html_df = pd.read_excel(
                file_path_3, skiprows=0, engine="openpyxl"
            )
        else:
            logging.info(f"{file_path_3} file not found")

        if os.path.isfile(file_path_4):

            logging.info(f"path to df {file_path_4}")
            self.failed_html_df = pd.read_excel(
                file_path_4, skiprows=0, engine="openpyxl"
            )
        else:
            logging.info(f"{file_path_4} file not found")

    def get_columns(self, file_id):
        """
        This function get the state & url columns from the google sheet and convert in the list.
        Args:
             file_id (str): This is the id of google sheet to open.
        Returns:
            state_name (List): List containing state name
            pdf_url (List): List containing urls

        """
        try:
            client = self.get_google_sheet_client(APIConfigs.path_to_api_key_json())

            worksheet = client.open_by_key(file_id)
            sheet = worksheet.get_worksheet(0)
            state_name = sheet.col_values(1)
            pdf_url = sheet.col_values(4)
            state_name = state_name[4:]
            pdf_url = pdf_url[4:]
            return state_name, pdf_url
        except Exception as e:
            logging.error(" Error! %s", e)
            return [], []

    async def crawl_data_from_gsheet(self):
        """
        Reads csv file from the path containing multiple links
        create main folder then create a folder with sheet name inside main folder
        crawl status tracker sheet and get new unfinished links
        Args:
            path_xlsx (str): Path to excel sheet.
        """

        os.makedirs(self.documents_directory, exist_ok=True)
        os.makedirs(self.record_csv, exist_ok=True)
        status_tracker_df = pd.read_csv(
            os.path.join(self.record_csv, f"{LinksFileName.primary_links()}")
        )
        status_tracker_df = status_tracker_df[
            status_tracker_df["In Depth Review Status"].isnull()
        ]
        state_list = status_tracker_df["State"].tolist()
        web_list = status_tracker_df[status_tracker_df.columns[4:]].to_numpy().tolist()
        clean_web_list = []
        for web in web_list:
            clean_lis = [x for x in web if str(x) != "nan"]
            clean_web_list.append(clean_lis)
        comb_list = []
        for i in range(len(clean_web_list)):
            for j in range(len(clean_web_list[i])):
                comb_list.append([state_list[i], clean_web_list[i][j]])
        orignal_links_df = pd.DataFrame(comb_list, columns=["States", "Links"])
        updated_links = os.path.join(
            self.record_csv, f"{LinksFileName.crawled_primary_links()}"
        )
        if not os.path.isfile(updated_links):
            updated_links_df = pd.DataFrame(columns=["States", "Links"])
            updated_links_df.to_csv(updated_links, header=True, index=False)
        else:
            updated_links_df = pd.read_csv(updated_links)
        remaining_links_df = pd.concat(
            [orignal_links_df, updated_links_df]
        ).drop_duplicates(keep=False)

        logging.info(f"remaining primary links {orignal_links_df}")

        state_names = remaining_links_df["States"].tolist()
        links = remaining_links_df["Links"].tolist()
        unique_states = np.unique(state_names)
        for state in unique_states:
            os.makedirs(f"{self.documents_directory}/{state}", exist_ok=True)
        with ThreadPoolExecutor(max_workers=8) as executor:
            loop = asyncio.get_event_loop()
            tasks = [
                loop.run_in_executor(executor, self.get_data, *(link, state))
                for state, link in zip(state_names, links)
            ]
            for response in await asyncio.gather(*tasks):
                pass

    def get_data(self, link, sheet_name):
        """
        If link is a document path then download document
        If link is html page then pass it to recursive crawler
        Args:
            sheet_name (str): Which sheet needs to be crawled.
            link (str): Primary link which has to be crawled
        """

        primary_link = link

        url = link.replace(" ", "")

        if not pd.isna(link):
            ext = link.split(".")[-1]
            ext = ext.split("?")[0]

            if ext in self.extensions:
                name = link_to_filename(url)
                name = self.remove_special_characters(name)
                name = name.replace("." + ext, "")

                path = f"{self.documents_directory}/{sheet_name}/{name}.{ext}"
                name = name + "." + ext
                self.download_file_from_link(url, path, sheet_name, name, primary_link)

            elif ext in self.websites:
                url = link.replace(" ", "")
                self.recurse_html_links(
                    url, self.html_crawl_depth, sheet_name, primary_link
                )

            else:
                url = link.replace(" ", "")
                self.recurse_html_links(
                    url, self.html_crawl_depth, sheet_name, primary_link
                )

        path = self.record_csv
        complete_data = [sheet_name, link]

        with open(
            os.path.join(path, f"{LinksFileName.crawled_primary_links()}"), "a"
        ) as f:
            writer = csv.writer(f)
            writer.writerow(complete_data)

    def check_time_to_save_links(self, wait_time, file_name, type=None):
        """
        Checks if wait time is over, then updates
        excel file with new successful doc links.
        Args:
            wait_time (int): Wait time till the file has to be updated.
            file_name (str): File to be updated
        """

        if type == "success_doc":
            save_links = self.save_success_doc_links

        elif type == "failed_doc":
            save_links = self.save_failed_doc_links

        elif type == "success_html":
            save_links = self.save_success_html_links

        elif type == "failed_html":
            save_links = self.save_failed_html_links

        logging.info("check time to save")
        wait_time_sec = wait_time * 60 * 60  # minutes to seconds
        last_update_time = 0

        while True:
            if last_update_time == 0:
                logging.info("time is zero")
                last_update_time = time.time()

            elif (time.time() - last_update_time) > wait_time_sec:
                logging.info("wait time up")
                save_links(file_name)
                last_update_time = time.time()

            else:
                time.sleep(wait_time_sec)

    def save_success_doc_links(self, file_name):
        """
        Save successful doc links in excel file
        Args:
            file_name (str): File name in which links have to be saved
        """
        path = self.record_csv
        excel_file_name = file_name
        extn = "xlsx"

        full_path = f"{path}/{excel_file_name}.{extn}"
        self.success_download_links_df.to_excel(full_path, index=False)

    def save_failed_doc_links(self, file_name):
        """
        Save failed doc links in excel file
        Args:
            file_name (str): File name in which links have to be saved
        """
        path = self.record_csv
        excel_file_name = file_name
        extn = "xlsx"

        full_path = f"{path}/{excel_file_name}.{extn}"
        self.error_doc_df.to_excel(full_path, index=False)

    def save_success_html_links(self, file_name):
        """
        Save successful html links in excel file
        Args:
            file_name (str): File name in which links have to be saved
        """

        path = self.record_csv
        excel_file_name = file_name
        extn = "xlsx"

        full_path = f"{path}/{excel_file_name}.{extn}"
        self.success_html_df.to_excel(full_path, index=False)

    def save_failed_html_links(self, file_name):
        """
        Save failed html links in excel file
        Args:
            file_name (str): File name in which links have to be saved
        """
        path = self.record_csv
        excel_file_name = file_name
        extn = "xlsx"

        full_path = f"{path}/{excel_file_name}.{extn}"
        self.failed_html_df.to_excel(full_path, index=False)

    def save_file_id(self):
        """
        Save file names and ids of downloaded files in csv file
        """
        all_file_names = []
        states = os.listdir(self.documents_directory)
        for state in states:
            files = os.listdir(os.path.join(self.documents_directory, state))
            all_file_names.append(files)
        all_names = [item for sublist in all_file_names for item in sublist]
        absolute_path = Path(self.documents_directory).parents[2]

        file_id_path = os.path.join(absolute_path, f"{LinksFileName.file_id_record()}")
        if not os.path.isfile(file_id_path):
            logging.info(f"{LinksFileName.file_id_record()} not found")
            df_names = pd.DataFrame(all_names, columns=["file_name"])
            df_names.insert(0, "file_id", df_names.index)
            df_names.to_csv(file_id_path, index=False)
        else:
            df_names = pd.read_csv(file_id_path)
            new_names = list(set(all_names) - set(df_names["file_name"].tolist()))
            for name in new_names:
                df_names.loc[df_names.shape[0]] = [df_names.shape[0], name]
            df_names.to_csv(file_id_path, index=False)

    def get_google_sheet_client(self, api_key_path):
        """
        Get google sheet api client
        Args:
            api_key_path (str): Path of google sheet api key
        Return:
            client(client): Google sheet api client

        """
        scopes = [
            "https://www.googleapis.com/auth/spreadsheets",
            "https://www.googleapis.com/auth/drive",
        ]
        credentials = Credentials.from_service_account_file(api_key_path, scopes=scopes)
        client = gspread.authorize(credentials)
        return client

    def get_google_storage_client(self, api_key_path):
        """
        Get google storage api client
        Args:
            api_key_path (str): Path of storage api key
        Return:
            client(client): Google storage api client

        """
        storage_client = storage.Client.from_service_account_json(api_key_path)
        return storage_client

    def update_google_storage(self):
        """
        Sync crawled data to google storage.
        """
        try:
            storage_client = self.get_google_storage_client(
                APIConfigs.path_to_storage_json()
            )
            bucket = storage_client.get_bucket(BUCKET_NAME)
            local_state_names = os.listdir(self.documents_directory)
            for state in local_state_names:
                state_files = os.listdir(os.path.join(self.documents_directory, state))
                if not state_files:
                    pass
                else:
                    for file in state_files:
                        bucket_path = os.path.join(BUCKET_FOLDER_NAME, state, file)
                        blob = bucket.blob(bucket_path)
                        blob.upload_from_filename(
                            os.path.join(self.documents_directory, state, file)
                        )

        except ValueError as e:
            logging.info("Unable to connect with storage client", e)
        except Forbidden as e:
            logging.info(f"Unable to upload data {e}")
        except ServiceUnavailable as e:
            logging.info(f"Unable to upload data {e}")
        except InternalServerError as e:
            logging.info(f"Unable to upload data {e}")
        except Exception as e:
            logging.info(f"Unable to upload data {e}")

    def sync_annotation_sheet(self):
        """
        Sync annotation spreadsheet to local xlsx file.
        """

        state_list_sheet_id = ExcelSheetIds.annotation_links_sheet_id()
        absoulte_path = Path(self.documents_directory).parents[2]
        try:
            client = self.get_google_sheet_client(APIConfigs.path_to_api_key_json())
            sheet = client.open_by_key(state_list_sheet_id)
            worksheet = sheet.get_worksheet(0)
            annotated_df = get_as_dataframe(worksheet)
            annotated_df.columns = annotated_df.iloc[0]
            annotated_df.to_excel(
                os.path.join(absoulte_path, f"{LinksFileName.annotated_xlsx()}"),
                header=True,
                index=False,
            )
            logging.info("input annotation file updated successfully")
        except ValueError as e:
            logging.error("Unable to connect sheet client", e)
        except gspread.GSpreadException as e:
            logging.error(f"Unable to download sheet {e}")
        except Exception as e:
            logging.error(f"Unable to download sheet {e}")

    def sync_input_sheet(self):
        """
        Sync input spreadsheet to local csv file.
        """

        state_list_sheet_id = ExcelSheetIds.primary_links_sheet_id()
        try:
            client = self.get_google_sheet_client(APIConfigs.path_to_api_key_json())
            sheet = client.open_by_key(state_list_sheet_id)
            worksheet = sheet.worksheet("Status Tracker")
            status_tracker_df = pd.DataFrame(worksheet.get_all_records())
            status_tracker_df = status_tracker_df[status_tracker_df["State"].notnull()]
            status_tracker_df.to_csv(
                os.path.join(self.record_csv, f"{LinksFileName.primary_links()}"),
                encoding="utf-8",
                header=True,
                index=False,
            )
            logging.info("input sheet updated successfully")
        except ValueError as e:
            logging.info("Unable to connect sheet client", e)
        except gspread.GSpreadException as e:
            logging.info(f"Unable to download sheet {e}")
        except Exception as e:
            logging.info(f"Unable to download sheet {e}")

    def sync_data_to_drive(self):
        """
        Sync local excel file to google sheet.
        """

        state_list_sheet_id = ExcelSheetIds.annotation_links_sheet_id()
        file_name = "state_library_" + str(datetime.now().strftime("%Y_%m_%d"))

        try:
            client = self.get_google_sheet_client(APIConfigs.path_to_api_key_json())
            copy_id = client.copy(
                state_list_sheet_id, title=file_name, copy_permissions=False
            )
            copy_id_str = str(copy_id)
            copy_id_str = copy_id_str.split("id:")[-1][:-1]
            record = [file_name, copy_id_str]
            path = os.path.join(
                self.record_csv, f"{LinksFileName.monthly_spread_sheet_record()}"
            )
            if not os.path.isfile(path):
                updated_record_df = pd.DataFrame(columns=["File_name", "File_id"])
                len_record = updated_record_df.shape[0]
                updated_record_df.loc[len_record] = record
                updated_record_df.to_csv(
                    path,
                    header=True,
                    index=False,
                )
            else:
                with open(path, "a") as f:
                    writer = csv.writer(f)
                    writer.writerow(record)
                worksheet = client.open(file_name)
                worksheet.share(
                    APIConfigs.email_account_of_gdrive(),
                    perm_type="user",
                    role="reader",
                )
            monthly_record_df = pd.read_csv(path)
            if monthly_record_df.shape[0] > 30:
                id_remove = monthly_record_df["File_id"][0]
                client.del_spreadsheet(id_remove)
                monthly_record_df = monthly_record_df.drop(monthly_record_df.index[0])
                monthly_record_df.to_csv(path, header=True, index=False)
            sheet = client.open_by_key(state_list_sheet_id)
            sheet = sheet.get_worksheet(0)

            state, name, url, date, modified_date = self.get_data_to_sync()
            sheet.update("A5", state)
            sheet.update("C5", name)
            sheet.update("D5", url)
            sheet.update("E5", date)
            sheet.update("F5", modified_date)

            logging.info("Sheet has been updated")

        except ValueError as e:
            logging.info("Unable to connect gspread client", e)
        except gspread.GSpreadException as e:
            logging.info("Unable to sync file", e)
        except Exception as e:
            logging.info("Unable to connect gspread client/file", e)

    def check_time_to_sync_sheets(self, wait_time, type=None):
        """
        Checks if wait time is over, then sync sheets
        Args:
            wait_time (int): wait time till the file has to be updated.
            type (str): function to call
        """

        if type == "update_primary_links":
            update_sheet = self.sync_input_sheet

        elif type == "update_downloaded_links":
            update_sheet = self.sync_data_to_drive

        elif type == "sync_primary_links":
            update_sheet = self.sync_crawled_links_sheet_to_drive

        # elif type == "upload_downloaded_data":
        #     update_sheet = self.update_google_storage
        elif type == "file_id":
            update_sheet = self.save_file_id
        elif type == "annotate_xlsx":
            update_sheet = self.sync_annotation_sheet

        logging.info("check time to save")
        wait_time_sec = wait_time * 60 * 60  # minutes to seconds
        last_update_time = 0

        while True:
            if last_update_time == 0:
                logging.info("time is zero")
                last_update_time = time.time()

            elif (time.time() - last_update_time) > wait_time_sec:
                logging.info("wait time up")
                update_sheet()
                last_update_time = time.time()

            else:
                time.sleep(wait_time_sec)

    def sync_crawled_links_sheet_to_drive(self):
        """
        Sync local complete crawled links csv file to google sheet.
        """
        path = os.path.join(self.record_csv, f"{LinksFileName.crawled_primary_links()}")
        if not os.path.isfile(path):
            logging.info("Local file not available")
        else:
            crawled_links = open(
                os.path.join(
                    self.record_csv, f"{LinksFileName.crawled_primary_links()}"
                ),
                "r",
            ).read()
            try:
                client = self.get_google_sheet_client(APIConfigs.path_to_api_key_json())

                file_name = "Complete_crawled_" + str(
                    datetime.now().strftime("%Y_%m_%d")
                )
                sheet = client.create(file_name)
                client.import_csv(sheet.id, crawled_links)
                sheet.share(
                    APIConfigs.email_account_of_gdrive(),
                    perm_type="user",
                    role="reader",
                )
                logging.info("Completed Primary Links Synced")
            except ValueError as e:
                logging.info(f"Unable to connect sheet client{e}")
            except gspread.GSpreadException as e:
                logging.info(f"Unable to sync Completed Primary Links{e}")
            except Exception as e:
                logging.info(f"Unable to sync Completed Primary Links{e}")
