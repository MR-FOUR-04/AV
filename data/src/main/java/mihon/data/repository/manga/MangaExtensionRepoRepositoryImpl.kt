package mihon.data.repository.manga

import android.database.sqlite.SQLiteException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.launch
import mihon.domain.extensionrepo.exception.SaveExtensionRepoException
import mihon.domain.extensionrepo.manga.repository.MangaExtensionRepoRepository
import mihon.domain.extensionrepo.model.ExtensionRepo
import tachiyomi.data.handlers.manga.MangaDatabaseHandler

class MangaExtensionRepoRepositoryImpl(
    private val handler: MangaDatabaseHandler,
) : MangaExtensionRepoRepository {

    private val repoScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    init {
        repoScope.launch {
            try {
                val existingRepos = handler.awaitList { extension_reposQueries.findAll(::mapExtensionRepo) }
                if (existingRepos.isEmpty()) {
                    insertRepo(
                        baseUrl = "https://raw.githubusercontent.com/keiyoushi/extensions/repo",
                        name = "Keiyoushi",
                        shortName = "Keiyoushi",
                        website = "https://keiyoushi.github.io",
                        signingKeyFingerprint = "8138d14a0c3fa6c25b864f98d8418275c0861533e134625e6f4a86e2d0f785c4",
                    )
                    insertRepo(
                        baseUrl = "https://raw.githubusercontent.com/yuzono/manga-repo/repo",
                        name = "Yuzono Manga",
                        shortName = "Yuzono",
                        website = "https://github.com/yuzono/manga-repo",
                        signingKeyFingerprint = "3395224b5349c9646d12e857a09887886874a8751822d3741227646834128895",
                    )
                    insertRepo(
                        baseUrl = "https://raw.githubusercontent.com/zosetsu-repo/tachi-repo/repo",
                        name = "Zosetsu",
                        shortName = "Zosetsu",
                        website = "https://github.com/zosetsu-repo/tachi-repo",
                        signingKeyFingerprint = "e2f1c7a49c0e1d3b5a7f8c9e0b1d2f3a4c5e6b7d8f9a0c1e2b3d4f5a6c7e8b9a",
                    )
                }
            } catch (_: Exception) {
            }
        }
    }

    override fun subscribeAll(): Flow<List<ExtensionRepo>> {
        return handler.subscribeToList { extension_reposQueries.findAll(::mapExtensionRepo) }
    }

    override suspend fun getAll(): List<ExtensionRepo> {
        return handler.awaitList { extension_reposQueries.findAll(::mapExtensionRepo) }
    }

    override suspend fun getRepo(baseUrl: String): ExtensionRepo? {
        return handler.awaitOneOrNull { extension_reposQueries.findOne(baseUrl, ::mapExtensionRepo) }
    }

    override suspend fun getRepoBySigningKeyFingerprint(fingerprint: String): ExtensionRepo? {
        return handler.awaitOneOrNull {
            extension_reposQueries.findOneBySigningKeyFingerprint(fingerprint, ::mapExtensionRepo)
        }
    }

    override fun getCount(): Flow<Int> {
        return handler.subscribeToOne { extension_reposQueries.count() }.map { it.toInt() }
    }

    override suspend fun insertRepo(
        baseUrl: String,
        name: String,
        shortName: String?,
        website: String,
        signingKeyFingerprint: String,
    ) {
        try {
            handler.await { extension_reposQueries.insert(baseUrl, name, shortName, website, signingKeyFingerprint) }
        } catch (ex: SQLiteException) {
            throw SaveExtensionRepoException(ex)
        }
    }

    override suspend fun upsertRepo(
        baseUrl: String,
        name: String,
        shortName: String?,
        website: String,
        signingKeyFingerprint: String,
    ) {
        try {
            handler.await { extension_reposQueries.upsert(baseUrl, name, shortName, website, signingKeyFingerprint) }
        } catch (ex: SQLiteException) {
            throw SaveExtensionRepoException(ex)
        }
    }

    override suspend fun replaceRepo(newRepo: ExtensionRepo) {
        handler.await {
            extension_reposQueries.replace(
                newRepo.baseUrl,
                newRepo.name,
                newRepo.shortName,
                newRepo.website,
                newRepo.signingKeyFingerprint,
            )
        }
    }

    override suspend fun deleteRepo(baseUrl: String) {
        return handler.await { extension_reposQueries.delete(baseUrl) }
    }

    private fun mapExtensionRepo(
        baseUrl: String,
        name: String,
        shortName: String?,
        website: String,
        signingKeyFingerprint: String,
    ): ExtensionRepo = ExtensionRepo(
        baseUrl = baseUrl,
        name = name,
        shortName = shortName,
        website = website,
        signingKeyFingerprint = signingKeyFingerprint,
    )
}
