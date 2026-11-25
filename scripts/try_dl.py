from sand.sample_product import products
from tempfile import TemporaryDirectory
from contextlib import contextmanager
from hygeos_core.import_utils import import_module
from hygeos_core import env

import argparse


dl = {
    'CDSE': 'sand.copernicus_dataspace.DownloadCDSE',
    'EUMDAC': 'sand.eumdac.DownloadEumDAC',
    'CNES': 'sand.cnes.DownloadCNES',
    'NASA': 'sand.nasa.DownloadNASA',
    'USGS': 'sand.usgs.DownloadUSGS',
}

parser = argparse.ArgumentParser('try_dl', description='Try to download an example of a product')
parser.add_argument('-s', '--sensor', help='Sensor to download', choices=list(products.keys()))
parser.add_argument('-d', '--dl', choices=list(dl.keys()), help='Provider to query')
parser.add_argument('-l', '--level', help='Product level', choices=['1','2'])
parser.add_argument('-v', '--verbose', action='store_true')
parser.add_argument('-k', '--keep', action='store_true')
args = parser.parse_args() 

@contextmanager
def get_tempdir(keep):
    if not keep: 
        with TemporaryDirectory() as tmpdir: yield tmpdir
    else: yield env.getdir('DIR_SAMPLES')

with get_tempdir(args.keep) as tmpdir:
    # d = dl[args.dl]()
    # params = products[args.sensor]['constraint']
    # params.update(collection_sand=args.sensor, level=int(args.level))
    d = import_module(dl['USGS'])()
    params = products['LANDSAT-9-OLI']['constraint']
    params.update(collection_sand='LANDSAT-9-OLI', level=1)
    ls = d.query(**params)
    d.download(ls[0], tmpdir)
    pass