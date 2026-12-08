-- e2e 初始化：覆盖单列主键、复合主键、无主键、多类型、DDL 目标表。
-- 行数刻意设计：t_big 20000 行 = 20 页（PAGE_SIZE=1000），足够在中途强杀。

CREATE TABLE t_order (
  id BIGINT PRIMARY KEY AUTO_INCREMENT,
  order_no VARCHAR(32) NOT NULL,
  amount DECIMAL(12,2) NOT NULL DEFAULT 0,
  status TINYINT NOT NULL DEFAULT 0,
  created_at DATETIME(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3),
  updated_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP
) ENGINE=InnoDB;

CREATE TABLE t_big (
  id BIGINT PRIMARY KEY,
  payload VARCHAR(64) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE t_composite (
  role_id BIGINT NOT NULL,
  menu_id BIGINT NOT NULL,
  granted TINYINT NOT NULL DEFAULT 1,
  PRIMARY KEY (role_id, menu_id)
) ENGINE=InnoDB;

CREATE TABLE t_nopk (
  k VARCHAR(32),
  v INT
) ENGINE=InnoDB;

CREATE TABLE t_user (
  id BIGINT PRIMARY KEY,
  name VARCHAR(64) NOT NULL,
  email VARCHAR(128),
  tags JSON
) ENGINE=InnoDB;

CREATE TABLE seq (n INT PRIMARY KEY) ENGINE=InnoDB;
INSERT INTO seq VALUES (0),(1),(2),(3),(4),(5),(6),(7),(8),(9);

-- 2000 行订单：覆盖快照分页与增量
INSERT INTO t_order (order_no, amount, status)
SELECT CONCAT('SO', LPAD(a.n*100+b.n*10+c.n+1, 8, '0')), (a.n*100+b.n*10+c.n)*1.25, (a.n+b.n+c.n) % 5
FROM seq a, seq b, seq c;

-- 50000 行：50 页，用于强杀续传（进度每 5 页落盘一次）
INSERT INTO t_big (id, payload)
SELECT a.n*10000+b.n*1000+c.n*100+d.n*10+e.n+1, CONCAT('p', a.n*10000+b.n*1000+c.n*100+d.n*10+e.n+1)
FROM seq a, seq b, seq c, seq d, seq e
LIMIT 50000;

INSERT INTO t_composite VALUES (1,10,1),(1,11,1),(2,10,0);
INSERT INTO t_nopk VALUES ('k1',1),('k2',2);
INSERT INTO t_user (id, name, email, tags) VALUES (1,'u1','u1@demo.test',JSON_OBJECT('level',1));
