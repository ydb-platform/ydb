# host_configs

Кластер {{ ydb-short-name }} состоит из множества узлов, для развертывания которых обычно используется одна или несколько типовых конфигураций серверов. Для того чтобы не повторять её описание для каждого узла, в файле конфигурации существует раздел `host_configs`, в котором перечислены используемые конфигурации, и им присвоены идентификаторы.

## Синтаксис

```yaml
host_configs:
- host_config_id: 1
  drive:
  - path: <path_to_device>
    type: <type>
    disk_scope: <disk_scope>  # необязательный атрибут
  - path: ...
- host_config_id: 2
  ...
```

Атрибут `host_config_id` задает числовой идентификатор конфигурации. В атрибуте `drive` содержится коллекция описаний подключенных дисков. Каждое описание состоит из двух обязательных атрибутов:

- `path` : Путь к смонтированному блочному устройству, например `/dev/disk/by-partlabel/ydb_disk_ssd_01`
- `type` : Тип физического носителя устройства: `ssd`, `nvme` или `rot` (rotational - HDD)

Необязательный атрибут `disk_scope` позволяет [разделить диски одного сервера на домены отказа](#disk-scope).

## Примеры

Одна конфигурация с идентификатором 1, с одним диском типа SSD, доступным по пути `/dev/disk/by-partlabel/ydb_disk_ssd_01`:

``` yaml
host_configs:
- host_config_id: 1
  drive:
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_01
    type: SSD
```

Две конфигурации с идентификаторами 1 (два SSD диска) и 2 (три SSD диска):

``` yaml
host_configs:
- host_config_id: 1
  drive:
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_01
    type: SSD
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_02
    type: SSD
- host_config_id: 2
  drive:
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_01
    type: SSD
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_02
    type: SSD
  - path: /dev/disk/by-partlabel/ydb_disk_ssd_03
    type: SSD
```

## Конфигурирование disk_scope {#disk-scope}

Строковая метка `disk_scope` объединяет диски одного сервера в [домены отказа](../../concepts/glossary.md#fail-domain). На разных серверах можно использовать одинаковые метки. Если при размещении учитываются эти метки, в каждом домене будет не более одного [VDisk](../../concepts/glossary.md#vdisk) из каждой [группы хранения](../../concepts/glossary.md#storage-group).

### Пример для режима block-4-2 на четырёх узлах {#disk-scope-example}

Для [конфигурации `block-4-2` на четырёх узлах](../../concepts/topology.md#reduced) нужно по два домена отказа на сервер. Если считать каждый диск отдельным доменом, на сервере с тремя и более дисками могут оказаться больше двух VDisk одной группы. Такая группа не выдержит отказа этого сервера.

В [шаблоне `ydbd_slice`](https://github.com/ydb-platform/ydb/blob/main/ydb/tools/ydbd_slice/baremetal/templates/block-4-2-4-nodes-fault-tolerant.yaml) параметр `fail_domain_type: disk_scope` указан на верхнем уровне и в `domains[].storage_pool_kinds[]`. Старые версии `ydbd` отклоняют это значение в `config.yaml`. Для совместимости с ними задайте параметры размещения `geometry` явно для статической группы и пулов хранения.

- Для [статической группы](../../concepts/glossary.md#static-group) укажите `geometry` в разделе [`self_management_config`](self_management_config.md#parameters).
- Для каждого [типа пула хранения](domains_config.md#domains-blob) укажите `geometry` в `storage_pool_types[].pool_config`. Динамические группы не наследуют параметры размещения статической группы.

В этом фрагменте [конфигурации V2](../../devops/configuration-management/configuration-v2/config-overview.md) область отказа соответствует дата-центру. При `domain_level_end: 60` домен отказа определяется местоположением сервера и меткой `disk_scope`. Идентификатор отдельного диска не учитывается.

На каждом сервере четыре SSD поровну распределены между `fail-domain-1` и `fail-domain-2`. В разделе [`hosts`](hosts.md) укажите `host_config_id: 1` для всех четырёх серверов и задайте каждому серверу уникальное местоположение.

```yaml
config:
  erasure: block-4-2
  default_disk_type: SSD
  self_management_config:
    enabled: true
    geometry:
      realm_level_begin: 10
      realm_level_end: 20
      domain_level_begin: 10
      domain_level_end: 60
  storage_pool_types:
  - kind: ssd
    pool_config:
      box_id: 1
      geometry:
        realm_level_begin: 10
        realm_level_end: 20
        domain_level_begin: 10
        domain_level_end: 60
  host_configs:
  - host_config_id: 1
    drive:
    - path: /dev/disk/by-partlabel/ydb_disk_ssd_01
      type: SSD
      disk_scope: fail-domain-1
    - path: /dev/disk/by-partlabel/ydb_disk_ssd_02
      type: SSD
      disk_scope: fail-domain-1
    - path: /dev/disk/by-partlabel/ydb_disk_ssd_03
      type: SSD
      disk_scope: fail-domain-2
    - path: /dev/disk/by-partlabel/ydb_disk_ssd_04
      type: SSD
      disk_scope: fail-domain-2
```

Каждая группа хранения занимает восемь доменов отказа, по два на сервер. При отказе одного сервера каждая группа теряет доступ к двум VDisk. Это максимально допустимое число отказов для `block-4-2`.

## Особенности Kubernetes {#host-configs-k8s}

{{ ydb-short-name }} Kubernetes operator монтирует NBS диски для Storage узлов на путь `/dev/kikimr_ssd_00`. Для их использования должна быть указана следующая конфигурация `host_configs`:

``` yaml
host_configs:
- host_config_id: 1
  drive:
  - path: /dev/kikimr_ssd_00
    type: SSD
```

Файлы с примерами конфигурации, поставляемые в составе {{ ydb-short-name }} Kubernetes operator, уже содержат такую секцию, и её не нужно менять.