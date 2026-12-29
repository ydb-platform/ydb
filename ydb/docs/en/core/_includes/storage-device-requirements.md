For {{ ydb-short-name }} to work efficiently, we recommend using physical (not virtual) disks with a capacity of at least 800 GiB as block devices.

For evaluation deployments, we recommend disks with a capacity of at least 80 GiB. Correct and uninterrupted operation with disks of this size is not guaranteed.

{% note warning %}

Configurations with disks less than 800 GiB or any types of storage system virtualization cannot be used for production services or system performance testing.

We don't recommend storing {{ ydb-short-name }} data on disks shared with other processes (for example, the operating system).

{% endnote %}
