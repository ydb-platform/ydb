import os.path as P

from devtools.yamaker.fileutil import subcopy
from devtools.yamaker.modules import Linkable, Switch
from devtools.yamaker.project import NixProject

CRYPTO_C_SRCS = [
    "crypto/bn/bn_asm.c",
    "crypto/aes/aes_core.c",
    "crypto/whrlpool/wp_block.c",
    "crypto/aes/aes_cbc.c",
    "crypto/armcap.c",
    "crypto/rc4/rc4_enc.c",
    "crypto/rc4/rc4_skey.c",
    "crypto/camellia/cmll_cbc.c",
    "crypto/camellia/camellia.c",
]


def post_install(self):
    def d(s):
        return self.dstdir + "/" + s

    # Move asm sources to asm/linux.
    subcopy(self.dstdir, d("asm/linux"), ["**/*.s"], move=True)
    with self.yamakes["crypto"] as m:
        cflags = [
            "-DAES_ASM",
            "-DGHASH_ASM",
            "-DOPENSSL_BN_ASM_GF2m",
            "-DOPENSSL_BN_ASM_MONT5",
            "-DPADLOCK_ASM",
            "-DX25519_ASM",
            "-DSHA256_ASM",
            "-DSHA512_ASM",
        ]
        m.CFLAGS = [flag for flag in m.CFLAGS if flag not in cflags]

        asm = {s for s in m.SRCS if s.endswith(".s")}
        m.SRCS -= asm
        m.after(
            "SRCS",
            Switch(
                dict(
                    {
                        "OS_LINUX AND ARCH_X86_64": Linkable(
                            SRCS={"../asm/linux/" + s for s in asm} | {"bn/asm/x86_64-gcc.c"},
                            CFLAGS=cflags,
                        ),
                        "OS_LINUX AND ARCH_AARCH64": Linkable(
                            # fmt: off
                            SRCS=[
                                "../asm/aarch64/crypto/aes/aesv8-armx.S",
                                "../asm/aarch64/crypto/aes/vpaes-armv8.S",
                                "../asm/aarch64/crypto/aes/bsaes-armv8.S",
                                "../asm/aarch64/crypto/ec/ecp_nistz256-armv8.S",
                                "../asm/aarch64/crypto/ec/ecp_sm2p256-armv8.S",
                                "../asm/aarch64/crypto/sm3/sm3-armv8.S",
                                "../asm/aarch64/crypto/chacha/chacha-armv8.S",
                                "../asm/aarch64/crypto/chacha/chacha-armv8-sve.S",
                                "../asm/aarch64/crypto/sha/sha1-armv8.S",
                                "../asm/aarch64/crypto/sha/keccak1600-armv8.S",
                                "../asm/aarch64/crypto/poly1305/poly1305-armv8.S",
                                "../asm/aarch64/crypto/sm4/sm4-armv8.S",
                                "../asm/aarch64/crypto/sm4/vpsm4-armv8.S",
                                "../asm/aarch64/crypto/sm4/vpsm4_ex-armv8.S",
                                "../asm/aarch64/crypto/arm64cpuid.S",
                                "../asm/aarch64/crypto/bn/armv8-mont.S",
                                "../asm/aarch64/crypto/md5/md5-aarch64.S",
                                "../asm/aarch64/crypto/modes/aes-gcm-armv8_64.S",
                                "../asm/aarch64/crypto/modes/ghashv8-armx.S",
                                "../asm/aarch64/crypto/modes/aes-gcm-armv8-unroll8_64.S",
                            ] + [
                                src.removeprefix("crypto/")
                                for src in CRYPTO_C_SRCS
                            ]
                            # fmt: on
                        ),
                    }
                )
            ),
        )
        # Shorten paths.
        m.SRCDIR = []
        m.SRCS = {P.relpath(s, "crypto") for s in m.SRCS}
        m.SRCS.add("../providers/implementations/rands/seeding/rand_cpu_arm64.c")
        m.SRCS -= {"dso/dso_dlfcn.c", "rand/rand_vms.c", "bn/asm/x86_64-gcc.c"}

    # Add suppression for ubsan, see also https://github.com/openssl/openssl/issues/22896
    with self.yamakes["crypto"] as m:
        m.after("NO_RUNTIME", "SUPPRESSIONS(ubsan.supp)")
        m.PEERDIR.add("library/cpp/sanitizer/include")
        m.CFLAGS.extend(["-DDSO_NONE", "-DAESNI_ASM"])

    self.yamakes["apps"].PEERDIR.add("library/cpp/sanitizer/include")


openssl = NixProject(
    arcdir="contrib/libs/openssl-3",
    nixattr="openssl",
    ignore_commands=["bash", "perl"],
    put_with={"openssl": ["apps"]},
    install_targets=["crypto", "openssl", "ssl"],
    put={"ssl": "."},
    disable_includes=[
        "efndef.h",
        "iosbdef.h",
        "rmidef.h",
        "sys/ldr.h",
        # if defined(OPENSSL_SYS_VXWORKS)
        "ioLib.h",
        "sockLib.h",
        "sysLib.h",
        "taskLib.h",
        "tickLib.h",
        "vxWorks.h",
        # if defined(OPENSSL_SYS_VMS)
        "descrip.h",
        "dvidef.h",
        "gen64def.h",
        "iledef.h",
        "iodef.h",
        "jpidef.h",
        "lib$routines.h",
        "libfildef.h",
        "libfisdef.h",
        "rms.h",
        "rmsdef.h",
        "times.h",
        "ssdef.h",
        "starlet.h",
        "str$routines.h",
        "stsdef.h",
        "syidef.h",
        "unixio.h",
        "spthread.h",
        "cextdecs.h(PROCESSHANDLE_GETMINE_)",
        "cextdecs.h(PROCESSHANDLE_DECOMPOSE_)",
        "cextdecs.h(PROCESS_DELAY_)",
        "spt_extensions.h",
        "fipscommon.h",
        "riscv_arch.def",
        "cipher_aes_ccm_hw_s390x.inc",
        "cipher_aes_ccm_hw_t4.inc",
        "cipher_aes_ccm_hw_rv64i.inc",
        "cipher_aes_ccm_hw_rv32i.inc",
        "cipher_aes_gcm_hw_s390x.inc",
        "cipher_aes_gcm_hw_t4.inc",
        "cipher_aes_gcm_hw_ppc.inc",
        "cipher_aes_gcm_hw_rv64i.inc",
        "cipher_aes_gcm_hw_rv32i.inc",
        "cipher_aes_hw_t4.inc",
        "cipher_aes_hw_s390x.inc",
        "cipher_aes_hw_rv64i.inc",
        "cipher_aes_hw_rv32i.inc",
        "cipher_aes_xts_s390x.inc",
        "cipher_camellia_hw_t4.inc",
        "cipher_sm4_ccm_hw_rv64i.inc",
        "cipher_sm4_gcm_hw_rv64i.inc",
        "cipher_sm4_hw_rv64i.inc",
        "cipher_sm4_xts_hw_rv64i.inc",
        # OPENSSL_NO_JITTER
        "jitterentropy.h",
        # OPENSSL_SYS_TANDEM
        "builtin.h",
        "tdmsig.h",
        # OPENSSL_NO_SCTP
        "netinet/sctp.h",
        # OPENSSL_NO_BROTLI
        "brotli/decode.h",
        "brotli/encode.h",
        # OPENSSL_NO_ZSTD
        "zstd.h",
        # SUN
        "atomic.h",
        # FreeBSD
        "sys/ktls.h",
        # Various
        "../crypto/aes/aes_core.c",
        "../vms_rms.h",
        "../bn_asm.c",
        "crypto/s390x_arch.h",
        "s390x_arch.h",
        "loongarch_arch.h",
        "LPdir_nyi.c",
        "LPdir_vms.c",
        "LPdir_win32.c",
        "LPdir_wince.c",
        "arch_32/f_impl.h",
        "arch_32/arch_intrinsics.h",
        "e_capi_err.h",
        "e_capi_err.c",
        "vms_term_sock.h",
    ],
    # fmt: off
    copy_sources=[
        "include/crypto/*.h",
        "include/openssl/*.h",
        "crypto/arm_arch.h",
        "crypto/rc4/rc4_local.h",
        "providers/implementations/ciphers/cipher_aes_hw_armv8.inc",
        "providers/implementations/ciphers/cipher_aes_gcm_hw_armv8.inc",
        "providers/implementations/rands/seeding/rand_cpu_arm64.c",
    ] + CRYPTO_C_SRCS,
    # fmt: on
    platform_dispatchers=[
        "crypto/buildinf.h",
        "include/crypto/bn_conf.h",
        "include/crypto/dso_conf.h",
        "include/openssl/opensslconf.h",
    ],
    keep_paths=[
        "asm/aarch64",
        "asm/android/",
        "asm/darwin/",
        "asm/darwin-arm64/",
        "asm/ios/",
        "asm/ppc64le/",
        "asm/windows/",
        "openssl.package.json",
        "sanitizers.h",
        "crypto/ubsan.supp",
    ],
    post_install=post_install,
)
