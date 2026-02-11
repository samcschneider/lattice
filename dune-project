(lang dune 3.0)
(name lattice)

(package
 (name lattice)
 (synopsis "Distributed messaging infrastructure: WAL, RocksDB, HLC, Raft, clustering")
 (depends
  (ocaml (>= 5.0))
  ctypes
  ctypes-foreign))

(package
 (name lattice_pg)
 (synopsis "PostgreSQL-backed consumer groups, projections, and event delivery for Lattice")
 (depends
  (ocaml (>= 5.0))
  (lattice (= :version))
  (lattice_event_bus (= :version))
  pgx
  pgx_unix))

(package
 (name lattice_event_bus)
 (synopsis "CloudEvents pub/sub event bus for Lattice")
 (depends
  (ocaml (>= 5.0))
  yojson))
