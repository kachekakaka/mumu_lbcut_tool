/** B 站传统投稿二级分区（tid）内置映射与搜索／格式化工具。 */

export interface BiliCategoryItem {
  id: number
  name: string
  parent: string
  keywords?: string
}

export interface BiliCategoryGroup {
  parent: string
  items: BiliCategoryItem[]
}

const RAW_GROUPS: Array<{ parent: string; items: Array<[number, string, string?]> }> = [
  {
    parent: '生活',
    items: [
      [21, '日常', 'vlog 聊天 直播 回放'],
      [138, '搞笑', '整活 沙雕'],
      [250, '出行', '旅游 户外 探店'],
      [251, '三农', '农村 田园'],
      [239, '家居房产', '装修 租房'],
      [161, '手工', 'diy'],
      [162, '绘画', '板绘 插画'],
      [254, '亲子', '母婴 育儿'],
    ],
  },
  {
    parent: '游戏',
    items: [
      [171, '电子竞技', '电竞 赛事 lol 王者 吃鸡 fps'],
      [172, '手机游戏', '手游 原神 王者荣耀 和平精英'],
      [17, '单机游戏', '主机 steam 实况'],
      [65, '网络游戏', '网游 mmo 端游'],
      [173, '桌游棋牌', '棋牌 卡牌 麻将 狼人杀'],
      [121, 'GMV', '游戏剪辑'],
      [136, '音游', '音乐游戏'],
      [19, 'Mugen'],
    ],
  },
  {
    parent: '娱乐',
    items: [
      [71, '综艺', '节目 访谈'],
      [241, '娱乐杂谈', '八卦 热点'],
      [242, '粉丝创作', '二创 饭制'],
      [137, '明星综合', '爱豆 艺人'],
    ],
  },
  {
    parent: '音乐',
    items: [
      [31, '翻唱', '唱歌 歌回 cover'],
      [29, '音乐现场', 'live 演唱会 舞台'],
      [28, '原创音乐', '原创'],
      [59, '演奏', '乐器 钢琴 吉他'],
      [30, 'VOCALOID·UTAU', 'v家 术力口'],
      [193, 'MV'],
      [130, '音乐综合', '电台 听歌'],
      [243, '乐评盘点'],
      [244, '音乐教学', '声乐'],
    ],
  },
  {
    parent: '舞蹈',
    items: [
      [20, '宅舞'],
      [198, '街舞', 'hiphop'],
      [199, '明星舞蹈', 'kpop 女团 男团'],
      [200, '中国舞', '古典舞 民族舞'],
      [255, '手势·网红舞', '手势舞'],
      [154, '舞蹈综合', '跳舞'],
      [156, '舞蹈教程'],
    ],
  },
  {
    parent: '知识',
    items: [
      [201, '科学科普', '科普'],
      [124, '社科·法律·心理', '法律 心理'],
      [228, '人文历史', '历史 文化'],
      [207, '财经商业', '理财 经济'],
      [208, '校园学习', '学习 考研 课程'],
      [209, '职业职场', '职场 面试'],
      [229, '设计·创意', '平面 建模'],
      [122, '野生技能协会', '经验 技巧'],
    ],
  },
  {
    parent: '科技',
    items: [
      [95, '数码', '手机 评测 硬件'],
      [230, '软件应用', '效率 工具'],
      [231, '计算机技术', '编程 代码 开发 ai'],
      [232, '科工机械', '工业 工程 机械'],
      [233, '极客DIY', '硬件 diy'],
    ],
  },
  {
    parent: '动画',
    items: [
      [24, 'MAD·AMV'],
      [25, 'MMD·3D'],
      [47, '短片·手书'],
      [257, '配音', '声优'],
      [210, '手办·模玩', '模型 胶'],
      [86, '特摄', '奥特曼 假面骑士'],
      [253, '动漫杂谈', '漫评'],
      [27, '综合', '二次元 虚拟主播 vtuber'],
    ],
  },
  {
    parent: '美食',
    items: [
      [76, '美食制作', '做饭 料理'],
      [212, '美食侦探', '探店'],
      [213, '美食测评', '试吃 开箱'],
      [214, '田园美食'],
      [215, '美食记录', '吃播'],
    ],
  },
  {
    parent: '动物圈',
    items: [
      [218, '喵星人', '猫'],
      [219, '汪星人', '狗'],
      [220, '大熊猫', '熊猫'],
      [221, '野生动物'],
      [222, '爬宠'],
      [75, '动物综合', '宠物'],
    ],
  },
  {
    parent: '时尚',
    items: [
      [157, '美妆护肤', '化妆 护肤'],
      [252, '仿妆cos', 'cosplay'],
      [158, '穿搭', '服装 搭配'],
      [159, '时尚潮流'],
    ],
  },
  {
    parent: '运动',
    items: [
      [235, '篮球', 'nba'],
      [249, '足球'],
      [164, '健身', '减脂 撸铁'],
      [236, '竞技体育'],
      [237, '运动文化'],
      [238, '运动综合'],
    ],
  },
  {
    parent: '汽车',
    items: [
      [245, '赛车'],
      [246, '改装玩车'],
      [247, '新能源车', '电车'],
      [240, '摩托车', '机车'],
      [227, '购车攻略', '试驾'],
      [176, '汽车生活'],
      [258, '汽车知识科普'],
    ],
  },
  {
    parent: '鬼畜',
    items: [
      [22, '鬼畜调教'],
      [26, '音MAD'],
      [126, '人力VOCALOID'],
      [216, '鬼畜剧场'],
      [127, '教程演示'],
    ],
  },
  {
    parent: '影视',
    items: [
      [182, '影视杂谈', '影评 解说'],
      [183, '影视剪辑', '混剪'],
      [85, '小剧场', '短片'],
      [184, '预告·资讯'],
    ],
  },
  {
    parent: '资讯',
    items: [
      [203, '热点', '新闻'],
      [204, '环球'],
      [205, '社会'],
      [206, '综合'],
    ],
  },
  {
    parent: '国创',
    items: [
      [153, '国产动画', '国漫'],
      [168, '国产原创相关'],
      [169, '布袋戏'],
      [195, '动态漫·广播剧'],
      [170, '资讯'],
    ],
  },
  {
    parent: '番剧',
    items: [
      [33, '连载动画'],
      [32, '完结动画'],
      [51, '资讯'],
      [152, '官方延伸'],
    ],
  },
]

export const BILI_CATEGORY_GROUPS: BiliCategoryGroup[] = RAW_GROUPS.map(group => ({
  parent: group.parent,
  items: group.items.map(([id, name, keywords]) => ({ id, name, parent: group.parent, keywords })),
}))

export const BILI_CATEGORY_BY_ID = new Map<number, BiliCategoryItem>(
  BILI_CATEGORY_GROUPS.flatMap(group => group.items.map(item => [item.id, item] as const)),
)

export function parseBiliCategoryId(raw: unknown): number | undefined {
  if (typeof raw === 'number') {
    return Number.isInteger(raw) && raw >= 1 && raw <= 65535 ? raw : undefined
  }
  if (typeof raw === 'string') {
    const trimmed = raw.trim()
    if (!/^[1-9][0-9]{0,4}$/.test(trimmed)) return undefined
    const parsed = Number(trimmed)
    return parsed >= 1 && parsed <= 65535 ? parsed : undefined
  }
  return undefined
}

export function formatBiliCategory(id: number | null | undefined): string {
  if (id == null) return ''
  const item = BILI_CATEGORY_BY_ID.get(id)
  if (!item) return `分区 ${id}`
  return `${item.parent} → ${item.name}（${item.id}）`
}

export function filterBiliCategoryGroups(query: string): BiliCategoryGroup[] {
  const needle = query.trim().toLowerCase()
  if (!needle) return BILI_CATEGORY_GROUPS
  const result: BiliCategoryGroup[] = []
  for (const group of BILI_CATEGORY_GROUPS) {
    const items = group.items.filter(item => {
      const hay = `${item.parent} ${item.name} ${item.id} ${item.keywords ?? ''}`.toLowerCase()
      return hay.includes(needle)
    })
    if (items.length) result.push({ parent: group.parent, items })
  }
  return result
}
