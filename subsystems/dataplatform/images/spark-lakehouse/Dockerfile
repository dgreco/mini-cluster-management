# The image of the data platform's Spark jobs (compute): Stackable's Spark
# image with Iceberg's Spark runtime among Spark's own jars, so a job has the
# catalog lakehouse without fetching anything at submission. With
# deps.packages every submission downloaded the jar (47 MB) from Maven
# Central through Ivy, which has no read timeout: on 2026-11-24 one download
# took 23 minutes (5 to 40 s otherwise) and the smoke test's checks of that
# job failed waiting for its driver. Built by make dataplatform-spark-image
# (arm64, the boards', and amd64), pushed to GHCR, pinned by digest in
# dataplatform_spark_image_name and _digest (group_vars/dataplatform.yml), which
# every job names: a job's sparkImage replaces its template's whole.
# The base is pinned by its index digest, the one the boards already hold
# (a board then pulls only the jar's layer), the jar by its SHA-256 (Maven
# Central's .sha256, .sha1 and .sha512 agree). A new Spark, Stackable or
# Iceberg version is a new image: change both lines, bump the tag, rebuild,
# re-pin (and dataplatform_spark_version with Spark's).
FROM oci.stackable.tech/sdp/spark-k8s:4.1.3-stackable26.11.0@sha256:24c00bcfc777f7f85f5b5477988194864be802a20004fdc4e5d4ebd3ef15cb04

# ADD writes a fetched file 0600 root: the jobs run as the image's user
ADD --chmod=0644 --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
    /stackable/spark/jars/
