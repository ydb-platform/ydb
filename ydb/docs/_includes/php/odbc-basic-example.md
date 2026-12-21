```php
<?php
$db = new PDO(
    'odbc:Driver=YDB;Endpoint=grpc://localhost:2136;Database=/local;AuthMode=Anonymous;AnsiSQL=1',
    '', '', [PDO::ATTR_ERRMODE => PDO::ERRMODE_EXCEPTION]
);

$db->exec("CREATE TABLE series (
    series_id Int32 NOT NULL, title Utf8,
    PRIMARY KEY (series_id)
)");
$db->exec("CREATE TABLE seasons (
    series_id Int32 NOT NULL, season_id Int32 NOT NULL, first_aired Int32,
    PRIMARY KEY (series_id, season_id)
)");
$db->exec("CREATE TABLE episodes (
    series_id Int32 NOT NULL, season_id Int32 NOT NULL, episode_id Int32 NOT NULL,
    title Utf8, air_date Int32,
    PRIMARY KEY (series_id, season_id, episode_id)
)");

$db->exec("UPSERT INTO series (series_id, title) VALUES (2, 'Silicon Valley')");
$db->exec("UPSERT INTO seasons (series_id, season_id, first_aired) VALUES (2, 5, 17615)");
$db->exec("UPSERT INTO episodes (series_id, season_id, episode_id, title, air_date) VALUES
    (2, 5, 1, 'Grow Fast or Die Slow', 17615),
    (2, 5, 2, 'Reorientation', 17622),
    (2, 5, 3, 'Chief Operating Officer', 17629),
    (2, 5, 4, 'Tech Evangelist', 17636)");

$seriesId = 2;
$seasonId = 5;
$db->beginTransaction();
try {
    $season = $db->prepare("SELECT s.title AS title, t.first_aired AS first_aired
        FROM series AS s
        INNER JOIN seasons AS t ON s.series_id = t.series_id
        WHERE s.series_id = ? AND t.season_id = ?");
    $season->bindValue(1, $seriesId, PDO::PARAM_INT);
    $season->bindValue(2, $seasonId, PDO::PARAM_INT);
    $season->execute();
    $row = $season->fetch(PDO::FETCH_ASSOC);
    $season->closeCursor();
    if ($row === false) {
        throw new RuntimeException('Season not found');
    }

    $start = (int) $row['first_aired'];
    $episodes = $db->prepare("SELECT episode_id, title FROM episodes
        WHERE series_id = ? AND season_id = ? AND air_date >= ? AND air_date < ?
        ORDER BY episode_id");
    $episodes->bindValue(1, $seriesId, PDO::PARAM_INT);
    $episodes->bindValue(2, $seasonId, PDO::PARAM_INT);
    $episodes->bindValue(3, $start, PDO::PARAM_INT);
    $episodes->bindValue(4, $start + 15, PDO::PARAM_INT);
    $episodes->execute();
    $rows = $episodes->fetchAll(PDO::FETCH_ASSOC);
    $episodes->closeCursor();
    $db->commit();
} catch (Throwable $error) {
    if ($db->inTransaction()) {
        $db->rollBack();
    }
    throw $error;
}

echo $row['title'], ", Season ", $seasonId, PHP_EOL;
foreach ($rows as $episode) {
    echo $episode['episode_id'], ". ", $episode['title'], PHP_EOL;
}
```
