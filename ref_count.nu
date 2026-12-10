use kunai_detect_compromise.nu *
let files = [
  "logs/ngsoti/15e67237cfda7a9b6cd6d27af76b315c79ad65daeec127f84128904b8c7757dd/kunai.jsonl.parquet",
  "logs/ngsoti/17d8569d683f39d71f051cc0d2d33a662e549635cd74460c72ba1e49224bc35c/kunai.jsonl.parquet",
  "logs/eventsreg.log.parquet"
]
for $f in $files {
  let b = (build_base $f 200000)
  let row = {
    file: ($f | path parse | get parent | path basename | str substring 0..7)
    execve: (detect_execve $b | polars collect | polars into-nu | length)
    file_create: (detect_file_create $b | polars collect | polars into-nu | length)
    connect: (detect_connect $b | polars collect | polars into-nu | length)
    send_data: (detect_send_data $b | polars collect | polars into-nu | length)
    dns_query: (detect_dns_query $b | polars collect | polars into-nu | length)
    kill: (detect_kill $b | polars collect | polars into-nu | length)
    bpf: (detect_bpf $b | polars collect | polars into-nu | length)
    mmap_exec: (detect_mmap_exec $b | polars collect | polars into-nu | length)
    prctl: (detect_prctl $b | polars collect | polars into-nu | length)
    ioc: (detect_ioc $b | polars collect | polars into-nu | length)
  }
  print $row
}
