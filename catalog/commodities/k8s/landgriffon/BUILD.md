# LandGriffon land, carbon and biodiversity layers (#824): build notes

Source: https://source.coop/vizzuality/lg-land-carbon-data (Zenodo 10.5281/zenodo.10048050),
CC BY 4.0, (c) Vizzuality 2023. Method: Gassert et al. 2023, bioRxiv 10.1101/2023.11.01.565036.
Code: https://github.com/Vizzuality/lg-landscape-indicators-processing (the indicator notebook was
last changed in 97396eb, 2023-10-29, two days before the files were uploaded).

## Layout

| layer | upstream file | value column | H3 native | parents |
|---|---|---|---|---|
| deforest | deforest_100m_cog.tif | deforest_fraction | 9 | 8, 0 |
| deforest-carbon | deforest_carbon_100m_cog.tif | deforest_carbon_tc_ha | 9 | 8, 0 |
| natcrop-expansion | natcrop_expansion_100m_cog.tif | natcrop_expansion_fraction | 9 | 8, 0 |
| natcrop-reduction | natcrop_reduction_100m_cog.tif | natcrop_reduction_fraction | 9 | 8, 0 |
| natcrop-bii | natcrop_bii_100m_cog.tif | natcrop_bii_score | 9 | 8, 0 |
| natcrop-flii | natcrop_fii_100m_cog.tif | natcrop_flii_score | 9 | 8, 0 |
| sluc-deforest | deforest_by_human_lu_50km_1000m_cog.tif | deforest_ha_per_ha_lu_yr | 8 | 0 |
| sluc-deforest-carbon | deforest_carbon_by_human_lu_50km_1000m_cog.tif | deforest_co2_t_per_ha_lu_yr | 8 | 0 |
| sluc-natcrop-net-conversion | natural_crop_net_conversion_by_human_lu_50km_1000m_cog.tif | natcrop_net_conversion_ha_per_ha_lu_yr | 8 | 0 |
| sluc-natcrop-bii-loss | natural_crop_bii_loss_by_human_lu_50km_1000m_cog.tif | natcrop_bii_loss_per_ha_lu | 8 | 0 |
| sluc-natcrop-flii-loss | natural_crop_flii_loss_by_human_lu_50km_1000m_cog.tif | natcrop_flii_loss_per_ha_lu_yr | 8 | 0 |

COG: `s3://public-commodities/landgriffon/<layer>-cog.tif` (upstream bytes, MD5-checked).
Hex: `s3://public-commodities/landgriffon/<layer>/hex/h0=*/data_0.parquet`, mean reducer.
STAC: `landgriffon/<layer>/collection.json` under `landgriffon/catalog.json`.

Order of jobs: `landgriffon-stage-raw.yaml`, `landgriffon-cogs.yaml`, the 11 generated workflows
(one at a time, `scripts/job-configmap.py <layer>/workflow.yaml --configmap <layer>/configmap.yaml`),
`landgriffon-publish-stac.yaml`, then `landgriffon-cleanup.yaml`.

## The source rasters (measured 2026-12-11, landgriffon-cogs.yaml, every pixel)

All Float32, EPSG:4326, no nodata declared. 100 m layers are 400752 x 200376 pixels of
0.000898315 degrees (deforest-carbon stops at 27.74 S: 131072 rows); 1 km layers are
40076 x 20038 pixels of 0.008983 degrees. Pixels poleward of 85 N and 85 S are NaN (5.6% of
the 100 m grids, 5.5% of the 1 km grids); oceans and land without impact are 0. No negative
values in any layer.

| layer | min | max | mean (finite pixels) | nonzero share |
|---|---|---|---|---|
| deforest | 0 | 1 | 0.00354 | 1.04% |
| deforest-carbon | 0 | 1081 | 0.387 | 1.16% |
| natcrop-expansion | 0 | 1 | 0.000517 | 0.121% |
| natcrop-reduction | 0 | 1 | 0.000299 | 0.083% |
| natcrop-bii | 0 | 1 | 0.000420 | 0.119% |
| natcrop-flii | 0 | 1 | 0.0000374 | 0.021% |
| sluc-deforest | 0 | 0.05 | 0.00303 | 23.1% |
| sluc-deforest-carbon | 0 | 117.8 | 0.826 | 21.2% |
| sluc-natcrop-net-conversion | 0 | 0.5 | 0.00897 | 13.0% |
| sluc-natcrop-bii-loss | 0 | 1 | 0.0289 | 21.7% |
| sluc-natcrop-flii-loss | 0 | 0.5 | 0.000776 | 13.0% |

The maxima match the caps in the code: the ratio per hectare of land use is capped at 1, then
deforestation is divided by 20 years (0.05) and net conversion and FLII loss by 2 years (0.5).
BII loss reaches 1, because the code never divides it by the two years (below).

Render rescales in gen_stac.py are about the 98th percentile of the nonzero values in each COG's
third-coarsest overview.

## BII and FLII labels

The upstream README labels `natural_crop_bii_loss_…` "Loss of forest integrity to cropland
expansion" and `natural_crop_flii_loss_…` "Loss of biodiversity intactness to cropland expansion".
That is a swap. In `notebooks/_01_compute_landscape_indicators.ipynb` (cell 6 and 7):

    "natcrop_flii_loss": flii.multiply(cropland_expansion),   # flii = FLII asset / 10000
    "natcrop_bii_loss": bii.multiply(cropland_expansion),     # bii = BIOINTACT 2020
    ...
    "natural_crop_flii_loss_by_human_lu": natcrop_flii_loss_by_human_lu,
    "natural_crop_bii_loss_by_human_lu": natcrop_bii_loss_by_human_lu,

so the file names are right and the README's descriptions are swapped. The paper lists the
indicators in the README's row order ("Loss of forest integrity", then "Loss of biodiversity
intactness") without tying them to files, which is likely how the swap happened. The 100 m files
`natcrop_bii_100m` and `natcrop_fii_100m` are the exports of `natcrop_bii_loss_100m` and
`natcrop_flii_loss_100m` (notebook 05), labeled correctly in the README.

The same cell annualizes FLII loss and net conversion but not BII loss:

    conversion_years = TARGET_YEAR - 2020
    natcrop_net_conversion_by_human_lu = natcrop_net_conversion_by_human_lu.divide(conversion_years)
    natcrop_flii_loss_by_human_lu = natcrop_flii_loss_by_human_lu.divide(conversion_years)

The measured maxima confirm it (BII loss 1, FLII loss 0.5). The STAC says the BII layer is a
two-year total. The paper says cropland indicators are annualized over two years.

## Hex sizing (probe, 2026-12-11)

One whole h0 of the 100 m deforest layer at resolution 9 (base cell 69, Amazon; 40,353,607
cells): 24 minutes on 4 cores, peak 9.3 GiB (kubectl top), 223 MB of parquet. The 100 m jobs
run at 12Gi, the 1 km jobs (resolution 8, about 5.8 million cells per h0) at 6Gi, all at
opportunistic priority since each pod is under an hour. Expected output: at most about 27 GB per
100 m layer and a few GB per 1 km layer, about 180 GB in all.
