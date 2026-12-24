(function () {
	let theme = localStorage.getItem('theme-preference') || 'system';
	if (theme === 'system') {
		theme = window.matchMedia('(prefers-color-scheme: light)').matches ? 'light' : 'dark';
	}
	document.documentElement.setAttribute('data-theme', theme === 'light' ? 'light' : 'dark');
})();
