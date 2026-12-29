#include "kernel_operator.h"

using namespace AscendC;

extern "C" __global__ __aicore__ void d2d_hbm_read_bw(
    GM_ADDR x, uint32_t totalBytes, uint32_t chunkBytes, uint32_t loops)
{
    TPipe pipe;
    TBuf<TPosition::VECCALC> buf;
    pipe.InitBuffer(buf, chunkBytes);
    LocalTensor<uint8_t> ub = buf.Get<uint8_t>();

    GlobalTensor<uint8_t> gx;
    gx.SetGlobalBuffer(reinterpret_cast<__gm__ uint8_t *>(x));

    int64_t blk = GetBlockIdx();
    int64_t nblk = GetBlockNum();
    if (nblk <= 0) {
        return;
    }
    uint64_t perBlock = static_cast<uint64_t>(totalBytes) / static_cast<uint64_t>(nblk);
    uint64_t base = static_cast<uint64_t>(blk) * perBlock;
    uint32_t chunk = chunkBytes;
    if (chunk > perBlock) {
        chunk = static_cast<uint32_t>(perBlock);
    }

    DataCopyParams params;
    params.blockCount = 1;
    params.blockLen = static_cast<uint16_t>(chunk / 32);
    params.srcStride = 0;
    params.dstStride = 0;

    for (uint32_t i = 0; i < loops; ++i) {
        uint64_t off = base + (static_cast<uint64_t>(i) * chunk) % perBlock;
        DataCopy(ub, gx[off], params);
    }
}
