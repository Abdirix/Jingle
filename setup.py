"""
    Setup
"""

from setuptools import setup, find_packages

source_packages = find_packages(include=[
    'scheduler', 'scheduler.*',
    'worker', 'worker.*',
    'utility', 'utility.*',
])

setup(name='Jinglescheduler',
      version='0.1',
      description='Jingle project Kubernetes Driver',
      author='YW',
      packages=['Jingle'] + [f'Jingle.{package}' for package in source_packages],
      package_dir={'Jingle': '.'},
      zip_safe=False)
