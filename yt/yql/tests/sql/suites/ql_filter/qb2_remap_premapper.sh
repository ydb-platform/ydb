#!/bin/sh

# The fixture's only Q byte is the value of x. Replacing it preserves binary YSON framing.
exec tr Q W
