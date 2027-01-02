#!/bin/bash
# fake systemctl: record the call
echo "systemctl $* on ${FAKE_HOST:-local}" >> "$SIM_STORE/systemctl.log"
