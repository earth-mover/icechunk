---
title: Blog
---
# Blog

A curated list of blog posts about Icechunk.

## 2026

<div class="grid cards" markdown>

-   [![The next generation of Icechunk: from data cubes to data collections](https://earthmover.io/images/blog/covers/icechunk-3-preview.svg){ loading=lazy }](https://www.earthmover.io/blog/icechunk-data-collections-preview)

    **[The next generation of Icechunk: from data cubes to data collections](https://www.earthmover.io/blog/icechunk-data-collections-preview)**

    *December 9, 2026* — An early preview of the next-generation Icechunk specification: data collections, where one repository holds hundreds of millions of arrays, searches them, and becomes its own catalog.

-   [![Fundamentals: What is zero-copy ingest?](https://earthmover.io/images/blog/covers/zero-copy-ingest.png){ loading=lazy }](https://www.earthmover.io/blog/zero-copy-ingest)

    **[Fundamentals: What is zero-copy ingest?](https://www.earthmover.io/blog/zero-copy-ingest)**

    *November 5, 2026* — Read data in HDF5, TIFF, or ND2 as Zarr without converting it, using virtual chunks in Icechunk.

-   [![Having it all: virtual and materialized data products](https://earthmover.io/images/blog/covers/virtual-and-materialized-data-products.gif){ loading=lazy }](https://www.earthmover.io/blog/virtual-and-materialized-data-products)

    **[Having it all: virtual and materialized data products](https://www.earthmover.io/blog/virtual-and-materialized-data-products)**

    *July 21, 2026* — A guest post from dynamical.org on combining virtual Icechunk Zarrs with materialized products for low-latency weather data.

-   [![Virtual chunks that just work — but securely](https://earthmover.io/images/blog/covers/arraylake-club-bouncer.jpg){ loading=lazy }](https://www.earthmover.io/blog/secure-virtual-chunks)

    **[Virtual chunks that just work — but securely](https://www.earthmover.io/blog/secure-virtual-chunks)**

    *June 10, 2026* — The design behind access control for virtual chunks, and why open-source Icechunk requires explicit authorization.

-   [![Icechunk Adopted by the National Weather Service](https://earthmover.io/images/blog/covers/icechunk-at-nws-cirrus.jpg){ loading=lazy }](https://www.earthmover.io/blog/icechunk-at-nws-cirrus)

    **[Icechunk Adopted by the National Weather Service: Earthmover Joins Booz Allen on NWS CIRRUS](https://www.earthmover.io/blog/icechunk-at-nws-cirrus)**

    *June 4, 2026* — Icechunk will serve as a core data format for NWS CIRRUS, NOAA's new cloud-based operational data platform for the National Weather Service.

-   [![Old format, no problem!](https://earthmover.io/images/blog/covers/virtual-zarr.jpg){ loading=lazy }](https://www.earthmover.io/blog/virtual-zarr)

    **[Old format, no problem! Cloud-optimizing the GOES-16 archive as Virtual Zarr](https://www.earthmover.io/blog/virtual-zarr)**

    *June 2, 2026* — Using VirtualiZarr and Icechunk to expose a massive archive of GOES-16 satellite imagery as a single cloud-optimized Zarr store, without copying any data.

-   [![Ship fast, break nothing, part 3](https://earthmover.io/images/blog/covers/icechunk-rigor-compat.png){ loading=lazy }](https://www.earthmover.io/blog/engineering-rigor-in-icechunk-part-3)

    **[Ship fast, break nothing: Engineering rigor in Icechunk with cross-version stateful compatibility testing](https://www.earthmover.io/blog/engineering-rigor-in-icechunk-part-3)**

    *May 21, 2026* — Using `third-wheel` and Hypothesis to interleave Icechunk 1.x and 2.x in a single stateful test, and the bugs that fell out.

-   [![Variable length chunks in Zarr](https://earthmover.io/images/blog/covers/zarr-variable-length-chunks.svg){ loading=lazy }](https://www.earthmover.io/blog/zarr-variable-length-chunks)

    **[Variable length chunks in Zarr](https://www.earthmover.io/blog/zarr-variable-length-chunks)**

    *May 5, 2026* — A new Zarr extension, the rectilinear chunk grid, lets you align chunk boundaries with the natural structure of your data instead of forcing a regular grid.

-   [![Ship fast, break nothing, part 2](https://earthmover.io/images/blog/covers/icechunk-toxiproxy.png){ loading=lazy }](https://www.earthmover.io/blog/engineering-rigor-in-icechunk-concurrency-fault-injection)

    **[Ship fast, break nothing: Engineering rigor in Icechunk with concurrency & fault injection testing](https://www.earthmover.io/blog/engineering-rigor-in-icechunk-concurrency-fault-injection)**

    *April 28, 2026* — Concurrency permutation testing with `shuttle` and fault injection with `toxiproxy` to harden Icechunk 2.

-   [![Designing a data pipeline for our highest-resolution dataset yet](./assets/blog/carbonplan-producing-ocr-data.png){ loading=lazy }](https://carbonplan.org/blog/producing-ocr-data)

    **[Designing a data pipeline for our highest-resolution dataset yet](https://carbonplan.org/blog/producing-ocr-data)**

    *April 22, 2026* — CarbonPlan on using Icechunk's transactional writes to build a fault-tolerant, idempotent pipeline for their highest-resolution wildfire risk dataset.

-   [![Ship fast, break nothing](https://earthmover.io/images/blog/covers/icechunk-rigor-swarm.png){ loading=lazy }](https://www.earthmover.io/blog/engineering-rigor-in-icechunk-part-1)

    **[Ship fast, break nothing: Engineering rigor in Icechunk with property and stateful testing](https://www.earthmover.io/blog/engineering-rigor-in-icechunk-part-1)**

    *April 22, 2026* — How property-based and stateful testing keep Icechunk reliable as it evolves.

-   [![Announcing Icechunk 2](https://earthmover.io/images/blog/covers/announcing-icechunk-2.png){ loading=lazy }](https://www.earthmover.io/blog/announcing-icechunk-2-better-consistency-performance-and-reliability-for-tensor-storage)

    **[Announcing Icechunk 2: Better Consistency, Performance, and Reliability for Tensor Storage](https://www.earthmover.io/blog/announcing-icechunk-2-better-consistency-performance-and-reliability-for-tensor-storage)**

    *April 9, 2026* — Release announcement for Icechunk 2, covering node rename, chunk reindexing, and performance wins.

-   [![Cursed venvs, Confident Releases](https://earthmover.io/images/blog/covers/cursed-venvs-confident-releases-testing-icechunk-across-major-versions.png){ loading=lazy }](https://www.earthmover.io/blog/cursed-venvs-confident-releases-testing-icechunk-across-major-versions)

    **[Cursed venvs, Confident Releases: Testing Icechunk Across Major Versions](https://www.earthmover.io/blog/cursed-venvs-confident-releases-testing-icechunk-across-major-versions)**

    *March 20, 2026* — Introducing `third-wheel`, the tool used to test cross-version compatibility for the Icechunk 2 release.

</div>

## 2025

<div class="grid cards" markdown>

-   [![Evolving our Tensor Storage Engine](https://earthmover.io/images/blog/covers/evolving-our-tensor-storage-engine-a-preview-of-icechunk-2.jpeg){ loading=lazy }](https://www.earthmover.io/blog/evolving-our-tensor-storage-engine-a-preview-of-icechunk-2)

    **[Evolving our Tensor Storage Engine: A Preview of Icechunk 2](https://www.earthmover.io/blog/evolving-our-tensor-storage-engine-a-preview-of-icechunk-2)**

    *December 2, 2025* — Preview of Icechunk 2 features and the migration path from 1.x.

-   [![I/O-Maxing Tensors in the Cloud](https://earthmover.io/images/blog/covers/i-o-maxing-tensors-in-the-cloud.png){ loading=lazy }](https://www.earthmover.io/blog/i-o-maxing-tensors-in-the-cloud)

    **[I/O-Maxing Tensors in the Cloud](https://www.earthmover.io/blog/i-o-maxing-tensors-in-the-cloud)**

    *November 25, 2025* — Zarr Python with Icechunk saturates the EC2–S3 network; benchmarks across chunk sizes and Zarr stacks.

-   [![Zarr Everywhere](https://developmentseed.org/static/a169ba6827b60c16d7853b7eb03e00ac/00db2/zarr%20blog%20cover.png){ loading=lazy }](https://developmentseed.org/blog/2025-10-13-zarr/)

    **[Zarr Everywhere](https://developmentseed.org/blog/2025-10-13-zarr/)**

    *October 13, 2025* — Development Seed's overview of their work on cloud-native array tooling, including Icechunk, VirtualiZarr, and Zarr v3 adoption across the ecosystem.

-   [![From 10 Minutes to 10 Seconds](https://earthmover.io/images/blog/covers/from-10-minutes-to-10-seconds-how-woods-hole-scientists-used-icechunk-to-optimize-ocean-data-access.jpg){ loading=lazy }](https://www.earthmover.io/blog/from-10-minutes-to-10-seconds-how-woods-hole-scientists-used-icechunk-to-optimize-ocean-data-access)

    **[From 10 Minutes to 10 Seconds: How Woods Hole Scientists used Icechunk to Optimize Ocean Data Access](https://www.earthmover.io/blog/from-10-minutes-to-10-seconds-how-woods-hole-scientists-used-icechunk-to-optimize-ocean-data-access)**

    *October 8, 2025* — Case study on converting OPeNDAP-served NetCDF to Icechunk for dramatic latency improvements.

-   [![Multi-Player Mode](https://earthmover.io/images/blog/covers/multi-player-mode-why-teams-that-use-zarr-need-icechunk.jpg){ loading=lazy }](https://www.earthmover.io/blog/multi-player-mode-why-teams-that-use-zarr-need-icechunk)

    **[Multi-Player Mode: Why Teams That Use Zarr Need Icechunk](https://www.earthmover.io/blog/multi-player-mode-why-teams-that-use-zarr-need-icechunk)**

    *August 25, 2025* — Why atomic updates, consistent snapshots, and Git-like version control matter for teams writing Zarr collaboratively.

-   [![Icechunk 1.0](https://earthmover.io/images/blog/covers/icechunk-1-0-production-grade-cloud-native-array-storage-is-here.png){ loading=lazy }](https://www.earthmover.io/blog/icechunk-1-0-production-grade-cloud-native-array-storage-is-here)

    **[Icechunk 1.0: Production-Grade Cloud-Native Array Storage Is Here](https://www.earthmover.io/blog/icechunk-1-0-production-grade-cloud-native-array-storage-is-here)**

    *July 10, 2025* — The stable 1.0 release: transactional safety, versioning, and virtual file references.

-   [![Everything you need to know about Icechunk garbage collection](https://earthmover.io/images/blog/covers/everything-you-need-to-know-about-icechunk-garbage-collection.png){ loading=lazy }](https://www.earthmover.io/blog/everything-you-need-to-know-about-icechunk-garbage-collection)

    **[Everything you need to know about Icechunk garbage collection](https://www.earthmover.io/blog/everything-you-need-to-know-about-icechunk-garbage-collection)**

    *May 30, 2025* — Practical guide to garbage collection and expiration for reclaiming storage.

-   [![Icechunk: Efficient storage of versioned array data](https://earthmover.io/images/blog/covers/icechunk-efficient-storage-of-versioned-array-data.png){ loading=lazy }](https://www.earthmover.io/blog/icechunk-efficient-storage-of-versioned-array-data)

    **[Icechunk: Efficient storage of versioned array data](https://www.earthmover.io/blog/icechunk-efficient-storage-of-versioned-array-data)**

    *May 14, 2025* — How Icechunk stores versioned data efficiently by avoiding chunk duplication.

-   [![Learning about Icechunk consistency](https://earthmover.io/images/blog/covers/learning-about-icechunk-consistency.png){ loading=lazy }](https://www.earthmover.io/blog/learning-about-icechunk-consistency)

    **[Learning about Icechunk consistency with a clichéd but instructive example](https://www.earthmover.io/blog/learning-about-icechunk-consistency)**

    *April 23, 2025* — Transaction semantics and conflict detection, illustrated with a bank-transfer analogy.

-   [![Exploring Icechunk scalability](https://earthmover.io/images/blog/covers/exploring-icechunk-scalability.png){ loading=lazy }](https://www.earthmover.io/blog/exploring-icechunk-scalability)

    **[Exploring Icechunk scalability: untangling S3's prefix story](https://www.earthmover.io/blog/exploring-icechunk-scalability)**

    *April 10, 2025* — Demonstrating that Icechunk scales to hundreds of thousands of requests per second on S3.

-   [![Solving NASA's Cloud Data Dilemma](https://earthmover.io/images/blog/covers/nasa-icechunk.webp){ loading=lazy }](https://www.earthmover.io/blog/nasa-icechunk)

    **[Solving NASA's Cloud Data Dilemma: How Icechunk Revolutionizes Earth Data Access](https://www.earthmover.io/blog/nasa-icechunk)**

    *March 27, 2025* — Case study on the Earthmover and Development Seed NASA pilot, enabling 100x faster cloud-native access to archival Earth science datasets without costly data migration.

-   [![Accelerating Xarray with Zarr-Python 3](https://earthmover.io/images/blog/covers/xarray-open-zarr-improvements.svg){ loading=lazy }](https://www.earthmover.io/blog/xarray-open-zarr-improvements)

    **[Accelerating Xarray with Zarr-Python 3](https://www.earthmover.io/blog/xarray-open-zarr-improvements)**

    *February 20, 2025* — Zarr-Python 3 performance work that makes loading large, deeply nested datasets like ARCO ERA5 up to 14x faster.

</div>

## 2024

<div class="grid cards" markdown>

-   [![Announcing Icechunk](https://earthmover.io/images/blog/covers/icechunk.png){ loading=lazy }](https://www.earthmover.io/blog/icechunk)

    **[Announcing Icechunk!](https://www.earthmover.io/blog/icechunk)**

    *October 15, 2024* — The original announcement introducing Icechunk as an open-source transactional storage engine for Zarr.

</div>
