### Бессерверная альтернатива традиционным базам данных {#2021-smi-serverless}

{% include notitle [overview_tag](../../tags.md#overview) %}

<<<<<<< HEAD:ydb/docs/ru/core/public-materials/_includes/publications/2021/Habr.md
![Бессерверная альтернатива традиционным базам данных](./_includes/serverless.png ={{pub-cover-size}})
=======
{% include notitle [overview_tag](../_includes/tags.md#overview) %}

![Бессерверная альтернатива традиционным базам данных](_assets/2021/serverless.png){width=700 height=400}
>>>>>>> 03fabfc8d18 (docs: replace deprecated image size syntax (#62796)):ydb/docs/ru/core/public-materials/publications/2021.md

Современная распределенная СУБД должна уметь поддерживать различные типы нагрузки, удовлетворяя запросы совершенно разных пользователей. СУБД {{ ydb-name }} позволяет не только хранить петабайты данных, поддерживать обработку миллионов запросов в секунду, но и предоставляет режим бессерверных вычислений. Эта платформа дает возможность обслуживать проекты с различными типами нагрузки: ключ-значение, традиционные веб-приложения на основе реляционной базы, а также документоориентированные базы данных.

В [статье](https://habr.com/ru/post/562746/) изложена:

* История появления {{ ydb-name }}.
* {{ ydb-name }} с точки зрения пользователя.
* Архитектура {{ ydb-name }}.
* Бессерверный режим в {{ ydb-name }}.

### Погружение в Serverless. Рождение {{ ydb-name }} {#2021-smi-inner-serverless}

{% include notitle [database_internals_tag](../../tags.md#database_internals) %}

<<<<<<< HEAD:ydb/docs/ru/core/public-materials/_includes/publications/2021/Habr.md
![Погружение в Serverless](./_includes/inner-serverless.png ={{pub-cover-size}})
=======
![Погружение в Serverless](_assets/2021/inner-serverless.png){width=700 height=400}
>>>>>>> 03fabfc8d18 (docs: replace deprecated image size syntax (#62796)):ydb/docs/ru/core/public-materials/publications/2021.md

Продолжение беседы с разработчиками экосистемы сервисов Serverless. В начале нашего путешествия Глеб Борисов описал ситуацию с Yandex Cloud Function, затем Данил Ошеров погрузил нас в мир протокола S3 и сервиса Object Storage. В этой [статье](https://habr.com/ru/post/552032/) [{{ team.fomichev.name }}]({{ team.fomichev.profile }})({{ team.fomichev.position }}) поделился подробностями о NewSQL.

### Мультиарендный подход Яндекса к построению инфраструктуры работы с данными {#2021-smi-multiarend}

{% include notitle [overview_tag](../../tags.md#overview) %}

@[YouTube](https://youtu.be/35Q2338ywEw)

Времена, когда для экземпляра базы данных выделялся отдельный компьютер, давно прошли. Сейчас повсюду управляемые решения, поднимающие необходимые процессы в виртуальных машинах. Для вычислений применяется еще более прогрессивный подход — «бессерверные вычисления», например AWS Lambda или Yandex Cloud Functions. И уж совсем на острие прогресса находятся бессерверные БД.

В [статье](https://habr.com/ru/company/yandex/blog/564854/) [{{ team.fomichev.name }}]({{ team.fomichev.profile }})({{ team.fomichev.position }}) рассказал о бессерверных решениях, которые еще до всеобщего хайпа стали популярны в Яндексе и по-прежнему используются для хранения и обработки данных.

### Готовим c serverless. Голосовой сервис записи к врачу и регистрации в поликлинике {#2021-smi-serverless-cook}

{% include notitle [use_cases_tag](../../tags.md#use_cases) %}

<<<<<<< HEAD:ydb/docs/ru/core/public-materials/_includes/publications/2021/Habr.md
![Готовим c serverless](./_includes/serverless-cook.png ={{pub-cover-size}})
=======
![Готовим c serverless](_assets/2021/serverless-cook.png){width=700 height=400}
>>>>>>> 03fabfc8d18 (docs: replace deprecated image size syntax (#62796)):ydb/docs/ru/core/public-materials/publications/2021.md

Какой serverless-стек нужен, из чего состоит сценарий и как может быть устроена система CRM на стороне Yandex Cloud? Коммуникационная платформа Voximplant и Yandex Cloud подготовили рецепт голосового сервиса регистрации и записи на прием к врачу в поликлинику. Впрочем, им можно воспользоваться и для других похожих serverless-задач.

В [статье](https://habr.com/ru/post/547970/):

* Устройство визуального конструктора Voximplant Kit.
* Разбор сценария входящего звонка.
* Устройство CRM-системы на стороне Yandex за API.
* Создание Yandex Database Serverless в Yandex Cloud.
