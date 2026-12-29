"""Names shared by inventory and orchestration without import cycles."""


def staging_root(config, group_id):
    uc = config["unity_catalog"]
    return f"/Volumes/{uc['catalog']}/{uc['control']}/{uc['staging_volume']}/{group_id}"
