import { PAGE, fetchRepositories, type FetchResult, type RepositoriesResponse, type SortOrder } from '#lib/api.js';
import { isFirstLoad } from '#lib/utils.js';
import type { PageLoad } from './$types';

export interface RepositoriesParams {
	/** The URL's sort order and filter, which the listing was read with. */
	order: SortOrder;
	filter: string;
	/** Still pending on the first load, which renders before it arrives. */
	repositories: FetchResult<RepositoriesResponse> | Promise<FetchResult<RepositoriesResponse>>;
}

export const load: PageLoad = async ({ url }): Promise<RepositoriesParams> => {
	const order = url.searchParams.get('order') === 'desc' ? 'desc' : 'asc';
	const filter = url.searchParams.get('q') ?? '';
	const repositories = fetchRepositories(order, filter, 0, PAGE);
	return { order, filter, repositories: isFirstLoad() ? repositories : await repositories };
};
