PRAGMA YqlSelect = "force";

SELECT `__kqp_win_acc_0_`, `__kqp_win_pos_1_`, `__kqp_win_peer_0_`,
    Sum(`__kqp_win_acc_0_`) OVER w AS total,
    Rank() OVER w AS rank
FROM (
    SELECT b + 2 AS `__kqp_win_acc_0_`, a + 1 AS `__kqp_win_pos_1_`,
        c + 1 AS `__kqp_win_peer_0_`
    FROM `/Root/t1`
)
WINDOW w AS (ORDER BY `__kqp_win_peer_0_`)
ORDER BY `__kqp_win_pos_1_`;
