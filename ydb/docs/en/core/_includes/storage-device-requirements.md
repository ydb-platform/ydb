For {{ ydb-short-name }} to work efficiently, we recommend using physical (not virtual) disks larger than 800 GB as block devices.

The hardware requirements set a minimum disk capacity of 80 GB. Reliable operation with disks of this size is not guaranteed. We recommend using such disks only for evaluation.

{% note warning %}

Configurations with disks less than 800 GB or any types of storage system virtualization cannot be used for production services or system performance testing.

We don't recommend storing {{ ydb-short-name }} data on disks shared with other processes (for example, the operating system).

{% endnote %}
