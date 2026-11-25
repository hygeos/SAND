from datetime import datetime, date, time
from pandas import DataFrame
from functools import reduce
from typing import Literal
from pathlib import Path

from sand.constraint import Time, Name, GeoType
from sand.results import Collection, SandQuery, SandProduct
from sand.utils import end_of_day
from hygeos_core.table import read_csv
from hygeos_core.tools import only
from hygeos_core import log

import requests
import ssl


class BaseDownload:
    """
    Base class for satellite data providers API access and download functionality.

    This class provides a common interface for interacting with different satellite data
    providers. It handles authentication, querying products, downloading data and metadata
    retrieval. Child classes must implement the abstract methods for specific provider APIs.

    Attributes:
        session (requests.Session): HTTP session for making API requests
        ssl_ctx (ssl.SSLContext): SSL context for secure connections
        available_collection (list): List of available collections from the provider
        api_collection (str): Name of the collection in provider's API format
        name_contains (list): List of naming constraints for products
    """

    # (connect_timeout, read_timeout) in seconds — override in a subclass if needed
    TIMEOUT = (10, 60)

    # Number of worker processes used by download_all(parallelized=True)
    nb_worker: int = 4

    def __init__(self, verbose: bool):
        self.verbose = verbose

    # Main functions to implement for each provider

    def _login(self) -> None:
        """
        Login to API server with credentials stored in .netrc file.
        """
        raise NotImplementedError

    def query(
        self,
        collection_sand: str,
        level: Literal[1, 2, 3] = 1,
        time: Time | None = None,
        geo: GeoType | None = None,
        name: Name | None = None,
        cloudcover_thres: int | None = None,
        api_collection: str | None = None,
    ) -> SandQuery:
        """
        Query products from the API server based on temporal and spatial constraints.

        Args:
            collection_sand (str): SAND collection name ('SENTINEL-2-MSI', 'SENTINEL-3-OLCI', etc.)
            level (int): Processing level (1, 2, or 3)
            time (Time, optional): Time constraint.
            geo (Geo, optional): Spatial constraint.
            name (Name, optional): Constraints over product name.
            cloudcover_thres (int): Upper bound for cloud cover in percentage,
            api_collection (list[str]): Name of deserved collection in API standard

        Returns:
            SandQuery: Query results containing matching products
        """
        raise NotImplementedError

    def download(
        self,
        product: SandProduct,
        dir: Path | str,
        if_exists: Literal["skip", "overwrite", "backup", "error"] = "skip",
    ) -> Path:
        """
        Download a product from the API server.

        Args:
            product (dict): Product metadata obtained from query results
            dir (Path|str): Directory where to save the downloaded product

        Returns:
            Path: Path to the downloaded product file
        """
        raise NotImplementedError

    def quicklook(self, product: SandProduct, dir: Path | str) -> Path:
        """
        Download a quicklook preview image for a product.

        Args:
            product (dict): Product metadata obtained from query results
            dir (Path|str): Directory where to save the quicklook image

        Returns:
            Path: Path to the downloaded quicklook image
        """
        raise NotImplementedError

    def metadata(self, product: SandProduct) -> dict:
        """
        Retrieve detailed metadata for a product.

        Args:
            product (dict): Basic product metadata obtained from query results

        Returns:
            dict: Detailed product metadata including:
                - attributes: Product attributes (e.g., cloud cover, quality flags)
                - assets: Available product assets (e.g., bands, ancillary data)
        """
        raise NotImplementedError

    def download_file(
        self, product_id: str, dir: Path | str, api_collection: str | None = None
    ) -> Path:
        """
        Download a specific product from API server by its product identifier

        Args:
            product_id (str): The identifier of the product to download with its extension
                (ex: S2A_MSIL1C_20190305T050701_N0207_R019_T44QLH_20190305T103028)
            dir (Path | str): Directory where to store the downloaded file
            api_collection (str, optional): Name of the API collection to query.
                If None, will determine from product_id pattern.

        Returns:
            Path: Path to the downloaded file
        """
        raise NotImplementedError

    # Visible functions already implemented
    def download_all(
        self,
        products,
        dir: Path | str,
        if_exists: Literal["skip", "overwrite", "backup", "error"] = "skip",
        parallelized: bool = False,
    ) -> list[Path]:
        """
        Download all products from API server resulting from a query.

        Args:
            products (SandQuery | list[SandProduct]): Products to download
            dir (Path|str): Directory where to save downloaded products
            if_exists (str, optional): Action to take if product exists:
                - 'skip': Skip download if file exists (default)
                - 'overwrite': Replace existing file
                - 'backup': Backup existing file before overwriting
                - 'error': Raise an error if file exists
            parallelized (bool, optional): If True, downloads products in parallel
                using multiple processes. Default is False.

        Returns:
            list[Path]: List of paths to downloaded product files
        """
        products = list(products)
        if not products:
            return []

        if parallelized:
            from multiprocessing import Pool

            workers = min(self.nb_worker, len(products))
            with Pool(
                workers, initializer=_init_worker, initargs=(type(self), self.verbose)
            ) as pool:
                args = [(p, str(dir), if_exists) for p in products]
                return pool.map(_worker_download, args)

        out = []
        for product in products:
            out.append(self.download(product, dir, if_exists))
        return out

    def get_available_collection(self) -> DataFrame:
        """
        Return every downloadable collections for selected provider
        """
        # Get list of available collections if not already done
        if not hasattr(self, "available_collection"):
            self._load_provider_properties()

        # Join with global information contained
        current_dir = Path(__file__).parent
        sensor = read_csv(current_dir / "sensors.csv")
        return Collection(self.available_collection, sensor)

    # Private functions

    def _load_provider_properties(self):
        """
        Load properties of the provider (collections, levels, etc)
        """
        provider_file = Path(__file__).parent / "collections" / f"{self.provider}.csv"
        log.check(provider_file.exists(), "Provider properties file is missing")
        provider_prop = read_csv(provider_file)
        self.available_collection = list(provider_prop["SAND_name"])
        return provider_prop

    def _load_sand_collection_properties(self, collection: str, level: int):
        """
        Retrieve properties for a specific SAND collection
        """
        props = self._load_provider_properties()
        self._get_collec_properties(collection, level, props)
        self.api_collection = self._retrieve_api_collec()
        return self._set_name_constraint()

    def _set_session(self):
        self.session = requests.Session()
        self.ssl_ctx = get_ssl_context()

    def _get_with_redirects(
        self, url: str, max_hops: int = 5, **kwargs
    ) -> requests.Response:
        """
        GET a URL, following redirects manually up to max_hops.

        Args:
            url (str): Initial URL to request
            max_hops (int): Maximum number of redirects to follow
            **kwargs: Extra keyword arguments passed to session.get

        Returns:
            requests.Response: Final response after following redirects
        """
        kwargs.setdefault("timeout", self.TIMEOUT)
        response = self.session.get(url, allow_redirects=False, **kwargs)
        hops = 0
        while response.status_code in (301, 302, 303, 307, 308) and hops < max_hops:
            if "Location" not in response.headers:
                raise ValueError(
                    f"Redirect without Location header (status {response.status_code})"
                )
            url = response.headers["Location"]
            response = self.session.get(url, verify=True, allow_redirects=True, **kwargs)
            hops += 1
        return response

    def _get_collec_properties(self, collection, level, properties):
        """
        Returns SAND collection properties
        """
        # Find SAND collection name
        log.check(
            collection in self.available_collection,
            f"Collection '{collection}' does not exist for this downloader,"
            " please use get_available_collection methods",
            e=ValueError,
        )
        collecs = properties[properties["SAND_name"] == collection]

        # Try to find specific level
        self.sand_props = collecs[collecs["level"] == level]

        if len(self.sand_props) == 0:
            raise ReferenceError(
                f"It is not possible to download level-{level} product for {collection}"
            )

    def _retrieve_api_collec(self):
        """
        Returns collection names used by API
        """
        return only(self.sand_props["collec"]).split(" ")

    def _set_name_constraint(self):
        """
        Function to add name constraint to list of user constraint
        """
        to_add = only(self.sand_props["contains"])
        return [] if str(to_add) == "nan" else to_add.split(" ")

    def _check_name(self, name, check_funcs) -> bool:
        return all(c[0](name, c[1]) for c in check_funcs)

    def _format_time(self, collection: str, t: Time | None) -> Time | None:
        """
        Function to check and format main arguments of query method

        Args:
            t (Time, optional): Time constraint.
        """
        # Check if void
        if t is None:
            return t

        # Open reference file
        ref_file = Path(__file__).parent / "sensors.csv"
        ref = read_csv(ref_file)
        ref = ref[ref["Name"] == collection]

        # Check format
        if t.start is None:
            t.start = datetime.fromisoformat(only(ref["launch_date"]))
        if isinstance(t.start, date) and not isinstance(t.start, datetime):
            t.start = datetime.combine(t.start, time(0))
        if t.end is None:
            t.end = datetime.now()
        elif isinstance(t.end, date) and not isinstance(t.end, datetime):
            t.end = end_of_day(datetime.combine(t.end, time(0)))
        assert isinstance(t.start, datetime) and isinstance(t.end, datetime)

        return t

    def __del__(self):
        if hasattr(self, "session"):
            self.session.close()


def raise_api_error(response: requests.Response) -> int:
    """
    Check HTTP response status code and raise appropriate error if needed.

    Args:
        response (dict): HTTP response object with status_code attribute

    Returns:
        int: Status code if response is successful (status < 300)
    """
    log.check(
        hasattr(response, "status_code"), "No status code in response", e=Exception
    )
    ref = read_csv(Path(__file__).parent / "html_status_code.csv")

    msg = "[{}] {}"
    status = response.status_code
    line = ref[ref["value"] == status]
    if status > 300:
        log.error(msg.format(only(line["tag"]), only(line["explain"]), e=RequestsError))
    return status


def check_too_many_matches(
    response: dict, returned_tag: str | list[str], hit_tag: str | list[str]
) -> None:
    """
    Check if an API query returned more matches than it can return in one response.

    Args:
        response (dict): API response containing result counts
        returned_tag (str|list[str]): Path to the number of returned results in response
        hit_tag (str|list[str]): Path to the total number of matches in response
    """
    returned = reduce(lambda x, k: x[k], returned_tag, response)
    matches = reduce(lambda x, k: x[k], hit_tag, response)

    if matches > returned:
        log.warning(
            f"The query returned too many matches ({matches}) "
            f"and exceeded the limit ({returned}) set by the provider."
        )


def get_ssl_context() -> ssl.SSLContext:
    """
    Returns an SSL context based on ``ssl_verify`` argument.

    :param ssl_verify: :attr:`~eodag.config.PluginConfig.ssl_verify` parameter
    :returns: An SSL context object.
    """
    ctx = ssl.create_default_context()
    ctx.check_hostname = True
    ctx.verify_mode = ssl.CERT_REQUIRED
    return ctx


class RequestsError(Exception):
    pass


# Process-local downloader instance for parallel downloads (one per worker process).
_WORKER_DOWNLOADER = None


def _init_worker(downloader_cls, verbose):
    """Initializer run once per worker process: build a fresh downloader instance."""
    global _WORKER_DOWNLOADER
    _WORKER_DOWNLOADER = downloader_cls(verbose=verbose)


def _worker_download(args):
    """Worker task: download a single product using the process-local downloader."""
    product, dir, if_exists = args
    return _WORKER_DOWNLOADER.download(product, dir, if_exists)
