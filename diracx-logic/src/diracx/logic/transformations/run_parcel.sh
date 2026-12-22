#!/bin/sh
# Run a parcel with cwltool, standing in for the parcel wrapper.
#
# Usage: run_parcel.sh <process.json[#entry]> <job.json>
#
# cwltool is installed with pip into a virtual environment first, so the
# worker node needs python3 and outbound internet access.
set -eu

python3 -m venv cwltool-venv
cwltool-venv/bin/pip install --quiet --disable-pip-version-check cwltool
exec cwltool-venv/bin/cwltool --no-container "$1" "$2"
