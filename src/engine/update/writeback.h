// Update policy. The WAL owner enforces the hard recovery limits.
static int defer_update(U staged, U folded, U logged) {
#ifdef NX_FAULTS
    if (getenv("NX_BULK_DISABLE_UPDATE_DEFER")) return 0;
#endif
    return staged < 96*CHUNK && logged < 32*CHUNK &&
           staged + folded < 192*CHUNK;
}
